import csv
from pathlib import Path
import socket
import tempfile
import threading
import unittest

import evaluate


class EvaluationTests(unittest.TestCase):
    def test_nearest_rank_percentiles(self):
        self.assertEqual(evaluate.percentile([4, 1, 3, 2], .5), 2)
        self.assertEqual(evaluate.percentile(list(range(1, 101)), .95), 95)
        self.assertEqual(evaluate.percentile([7], .95), 7)

    def test_csv_limit_and_original_order(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.csv"
            with path.open("w", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerow(["timestamp", "visitorid", "event", "itemid", "transactionid"])
                writer.writerow([200, 1, "view", 2, ""])
                writer.writerow([100, 2, "transaction", 3, 4])
            events = evaluate.load_events(path, 2)
            self.assertEqual([e["timestamp"] for e in events], [200, 100])
            self.assertIsNone(events[0]["transactionid"])
            self.assertEqual(events[1]["transactionid"], 4)
            self.assertEqual(len(evaluate.load_events(path, 1)), 1)
            with self.assertRaises(ValueError):
                evaluate.load_events(path, 3)

    def test_fragmented_response_and_eof(self):
        left, right = socket.socketpair()
        def send():
            with right:
                for byte in b"hello":
                    right.sendall(bytes([byte]))
        worker = threading.Thread(target=send)
        worker.start()
        try:
            self.assertEqual(evaluate.exact(left, 5), b"hello")
            with self.assertRaises(ConnectionError):
                evaluate.exact(left, 1)
        finally:
            left.close()
            worker.join()


if __name__ == "__main__":
    unittest.main()
