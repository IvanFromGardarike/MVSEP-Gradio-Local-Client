import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import mvsep_webui as app


class QueueTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = tmp.name
        self.worker = app.Worker()
        self.addCleanup(self.worker.pool.shutdown)
        for key, value in (("DB_PATH", os.path.join(tmp.name, "jobs.db")),
                           ("WORKER", self.worker)):
            p = patch.object(app, key, value)
            p.start()
            self.addCleanup(p.stop)
        app.init_db()
        self.jid = app.add_job("song.wav", self.root, "1", {}, "1")

    def test_expired_download(self):
        app.update_job(self.jid, status="Download", hash="abc", hash_time=1)
        with patch.object(app, "check_result", return_value={"status": "not_found"}):
            self.worker._run_poll(self.jid)
        self.assertEqual(app.get_job(self.jid)["status"], "Error")

    def test_unknown_status_is_bounded(self):
        app.update_job(self.jid, status="Process", hash="abc", poll_fail=app.MAX_POLL_FAILS - 1)
        with patch.object(app, "check_result", return_value={"status": "other", "success": True}):
            self.worker._run_poll(self.jid)
        self.assertEqual(app.get_job(self.jid)["status"], "Error")

    def test_parallel_folders(self):
        with ThreadPoolExecutor(4) as pool:
            paths = list(pool.map(lambda i: app.build_job_out_dir(self.root, "song.wav", i), range(8)))
        self.assertEqual(len(set(paths)), 8)
        self.assertTrue(all(os.path.isdir(p) for p in paths))

    def download(self, files):
        def save(url, name, folder, *_):
            Path(folder, name).write_text(url)
        app.update_job(self.jid, status="Process")
        with patch.object(app, "download_file", side_effect=save):
            self.worker._handle_done(self.jid, app.get_job(self.jid), {"files": files}, None)
        return app.get_job(self.jid)

    def test_collisions(self):
        names = ["a?.wav", "a*.wav", "A_.wav", "a_.wav.part"]
        row = self.download([{"download": n, "url": str(i)} for i, n in enumerate(names)])
        self.assertEqual(row["status"], "Complete")
        self.assertEqual({p.read_text() for p in Path(row["result_dir"]).iterdir()},
                         {"0", "1", "2", "3"})

    def test_missing_url(self):
        row = self.download([{"url": "one"}, {}, None])
        self.assertEqual(row["status"], "Download")
        self.assertEqual(row["attempts"], 1)

    def test_clean(self):
        for status in ("Added", "Uploading", "Process", "Download", "Error", "Cancelled", "Complete"):
            jid = app.add_job(status, self.root, "1", {}, "1")
            app.update_job(jid, status=status)
        app.on_clean_table(True)
        with app.db() as c:
            self.assertEqual(c.execute("SELECT COUNT(*) FROM Log").fetchone()[0], 5)
            self.assertEqual({r[0] for r in c.execute("SELECT status FROM Jobs")},
                             {"Added", "Uploading", "Process", "Download"})

    def test_cancel_during_upload(self):
        app.update_job(self.jid, status="Uploading")
        self.worker.inflight.add(self.jid)
        app.on_cancel(self.jid)
        self.assertIn(self.jid, self.worker.cancel_ids)
        self.worker._fail(self.jid, "late error")
        self.assertEqual(app.get_job(self.jid)["status"], "Cancelled")
        with self.assertRaises(app.gr.Error):
            app.on_retry(self.jid)
        self.worker.inflight.remove(self.jid)
        app.on_retry(self.jid)
        self.assertEqual(app.get_job(self.jid)["status"], "Added")

    def test_duplicate(self):
        self.assertTrue(app.is_duplicate("song.wav", "1", {}, self.root, "1"))
        self.assertFalse(app.is_duplicate("song.wav", "1", {}, self.root, "2"))
        self.assertFalse(app.is_duplicate("song.wav", "1", {}, "other", "1"))

    def test_open_before_download(self):
        with patch.object(app, "open_path") as launch, patch.object(app.gr, "Info", create=True):
            app.on_open_folder(self.jid)
            launch.assert_called_once_with(self.root)
        self.assertFalse(Path(self.root, "song").exists())
