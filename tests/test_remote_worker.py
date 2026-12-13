"""Remote worker tests use synthetic audio and fake RPCs, never production."""

import pathlib
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import grpc

from proto import whisper_pb2 as pb
from whisper.inference import InferenceStopped, TranscriptionResult
from whisper.limits import MAX_RESULT_BYTES
from whisper.remote_worker import Config, RemoteWorker, RemoteWorkerPool, read_token
from whisper.worker_health import healthy


class Offline(grpc.RpcError):
    pass


class Transient(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.UNAVAILABLE


class FakeStub:
    def __init__(self):
        self.heartbeats = []
        self.completed = []
        self.failed = []
        self.accepted = True
        self.audio = b"synthetic"
        self.calls = []
        self.availability = []
        self.heartbeat_seen = threading.Event()

    def _record(self, kwargs):
        assert kwargs["timeout"] > 0
        assert kwargs["metadata"] == (
            ("authorization", "Bearer synthetic-worker-token-at-least-32-characters"),
        )

    def Download(self, request, **kwargs):
        self._record(kwargs)
        return iter([pb.WorkerAudioChunk(data=self.audio)])

    def ReportAvailability(self, request, **kwargs):
        self._record(kwargs)
        self.availability.append(request)
        return pb.WorkerAvailabilityResponse(accepted=True, ttl_seconds=90)

    def Heartbeat(self, request, **kwargs):
        self._record(kwargs)
        self.heartbeats.append(request)
        self.heartbeat_seen.set()
        return pb.WorkerAck(accepted=self.accepted)

    def Complete(self, request, **kwargs):
        self._record(kwargs)
        self.completed.append(request)
        return pb.WorkerAck(accepted=self.accepted)

    def Fail(self, request, **kwargs):
        self._record(kwargs)
        self.failed.append(request)
        return pb.WorkerAck(accepted=True)


class FakeEngine:
    def __init__(self, stub, *, wait=0, error=False):
        self.stub = stub
        self.wait = wait
        self.error = error
        self.path = None
        self.active = threading.Event()

    def transcribe(self, path, *, should_stop, on_progress, **kwargs):
        self.path = pathlib.Path(path)
        assert self.path.read_bytes() == b"synthetic"
        self.active.set()
        self.stub.heartbeat_seen.wait(1)
        until = time.monotonic() + self.wait
        while time.monotonic() < until:
            if should_stop.wait(0.01):
                raise InferenceStopped()
        if self.error:
            raise RuntimeError("sensitive exception must never be sent")
        on_progress(50)
        return TranscriptionResult("synthetic transcript", [])


def config(**kwargs):
    return Config("localhost:50055", "/unused/test-token", "test-worker", **kwargs)


def claim(**kwargs):
    values = dict(
        job_id="synthetic-job",
        lease_token="lease-one",
        lease_seconds=1,
        input_size=9,
        format="../untrusted",
        options=pb.TranscriptionOptions(preset="voice"),
    )
    values.update(kwargs)
    return pb.WorkerClaimResponse(**values)


class RemoteWorkerTests(unittest.TestCase):
    def test_reporter_cannot_reregister_a_drained_slot(self):
        stub = FakeStub()
        worker = RemoteWorker(
            config(), stub, None, "synthetic-worker-token-at-least-32-characters"
        )
        worker._report_availability(True)
        worker._drained.set()
        worker._report_availability(False)
        worker._report_availability(True)  # Reporter that was already queued.
        self.assertEqual([r.ready for r in stub.availability], [True, False, False])
        worker._drained.clear()
        worker._report_availability(True)
        self.assertTrue(stub.availability[-1].ready)

    def test_lost_lease_in_one_slot_does_not_stop_another_slot(self):
        stub = FakeStub()
        lock = threading.Lock()
        assigned = set()
        finished = threading.Event()
        engine = FakeEngine(stub, wait=0.1)
        pool = RemoteWorkerPool(
            config(concurrency=2, poll_interval=0.01),
            stub,
            engine,
            "synthetic-worker-token-at-least-32-characters",
        )

        def do_claim(request, **kwargs):
            with lock:
                if request.instance_id in assigned:
                    return pb.WorkerClaimResponse()
                index = len(assigned)
                assigned.add(request.instance_id)
                return claim(job_id=str(index), lease_token=str(index))

        def heartbeat(request, **kwargs):
            stub.heartbeats.append(request)
            return pb.WorkerAck(accepted=request.lease_token != "0")

        complete = stub.Complete

        def do_complete(request, **kwargs):
            result = complete(request, **kwargs)
            finished.set()
            return result

        stub.Claim = do_claim
        stub.Heartbeat = heartbeat
        stub.Complete = do_complete
        thread = threading.Thread(target=pool.run_forever)
        thread.start()
        try:
            self.assertTrue(finished.wait(3))
        finally:
            pool.stop.set()
            thread.join(3)
        self.assertEqual([r.job_id for r in stub.completed], ["1"])
        self.assertFalse(stub.failed)
        self.assertFalse(thread.is_alive())

    def test_pool_shares_engine_and_drains_only_after_every_task_finishes(self):
        with tempfile.TemporaryDirectory() as temp:
            marker = pathlib.Path(temp) / "drained"
            health = str(pathlib.Path(temp) / "ready")
            stub = FakeStub()
            started = threading.Barrier(3)
            releases = [threading.Event(), threading.Event()]
            lock = threading.Lock()
            calls = []
            processed = []

            class Engine:
                def transcribe(self, path, **kwargs):
                    with lock:
                        index = len(processed)
                        processed.append(path)
                    started.wait(timeout=3)
                    if not releases[index].wait(3):
                        raise TimeoutError()
                    return TranscriptionResult(str(index), [])

            engine = Engine()
            pool = RemoteWorkerPool(
                config(concurrency=2, poll_interval=0.01, health_file=health),
                stub,
                engine,
                "synthetic-worker-token-at-least-32-characters",
            )
            assigned = set()

            def do_claim(request, **kwargs):
                with lock:
                    calls.append(request.instance_id)
                    if request.instance_id in assigned:
                        return pb.WorkerClaimResponse()
                    assigned.add(request.instance_id)
                    return claim(
                        job_id=request.instance_id, lease_token=request.instance_id
                    )

            stub.Claim = do_claim
            with patch("whisper.remote_worker.DRAIN_FILE", marker):
                thread = threading.Thread(target=pool.run_forever)
                thread.start()
                try:
                    started.wait(timeout=3)
                    self.assertTrue(healthy(health))
                    self.assertEqual(len(set(calls)), 2)
                    self.assertTrue(all(w.engine is engine for w in pool.workers))
                    self.assertNotEqual(processed[0], processed[1])
                    pool.drain.set()
                    releases[0].set()
                    deadline = time.monotonic() + 2
                    while len(stub.completed) < 1 and time.monotonic() < deadline:
                        time.sleep(0.01)
                    self.assertEqual(len(stub.completed), 1)
                    self.assertFalse(marker.exists())
                    releases[1].set()
                    deadline = time.monotonic() + 2
                    while not marker.exists() and time.monotonic() < deadline:
                        time.sleep(0.01)
                    self.assertTrue(marker.exists())
                    self.assertFalse(healthy(health))
                    self.assertEqual(len(stub.completed), 2)
                    self.assertEqual(len(calls), 2)
                    self.assertTrue(
                        all(not w._available.is_set() for w in pool.workers)
                    )
                    pool.drain.clear()
                    deadline = time.monotonic() + 2
                    while not healthy(health) and time.monotonic() < deadline:
                        time.sleep(0.01)
                    self.assertTrue(healthy(health))
                    self.assertFalse(marker.exists())
                finally:
                    for release in releases:
                        release.set()
                    pool.stop.set()
                    thread.join(3)
                self.assertFalse(thread.is_alive())
                self.assertFalse(healthy(health))

    def test_drain_finishes_current_task_and_resumes_without_claiming(self):
        with tempfile.TemporaryDirectory() as temp:
            marker = pathlib.Path(temp) / "drained"
            stub = FakeStub()
            engine = FakeEngine(stub, wait=0.1)
            worker = RemoteWorker(
                config(poll_interval=0.01),
                stub,
                engine,
                "synthetic-worker-token-at-least-32-characters",
            )
            claims = []

            def do_claim(*args, **kwargs):
                claims.append(1)
                return claim() if len(claims) == 1 else pb.WorkerClaimResponse()

            stub.Claim = do_claim
            with patch("whisper.remote_worker.DRAIN_FILE", marker):
                thread = threading.Thread(target=worker.run_forever)
                thread.start()
                try:
                    self.assertTrue(engine.active.wait(1))
                    worker.drain.set()
                    until = time.monotonic() + 2
                    while not marker.exists() and time.monotonic() < until:
                        time.sleep(0.01)
                    self.assertTrue(marker.exists())
                    self.assertEqual(len(stub.completed), 1)
                    self.assertEqual(len(claims), 1)
                    self.assertFalse(stub.availability[-1].ready)
                    worker.drain.clear()
                    until = time.monotonic() + 2
                    while len(claims) == 1 and time.monotonic() < until:
                        time.sleep(0.01)
                    self.assertGreater(len(claims), 1)
                    self.assertFalse(marker.exists())
                finally:
                    worker.stop.set()
                    thread.join(2)

    def test_container_readiness_tracks_successful_availability_reports(self):
        with tempfile.TemporaryDirectory() as temp:
            path = str(pathlib.Path(temp) / "ready")
            stub = FakeStub()
            worker = RemoteWorker(
                config(health_file=path),
                stub,
                None,
                "synthetic-worker-token-at-least-32-characters",
            )
            worker._report_availability(True)
            self.assertTrue(healthy(path))
            worker._report_availability(False)
            self.assertFalse(healthy(path))
            worker._report_availability(True)
            with (
                patch.object(stub, "ReportAvailability", side_effect=Offline),
                patch.object(worker.stop, "wait", side_effect=[False, True]),
                self.assertLogs("whisper.remote_worker", level="WARNING"),
            ):
                worker._report_availability_loop(0.01)
            self.assertFalse(healthy(path))
            self.assertFalse(worker._available.is_set())

    def test_availability_is_reported_while_busy_and_withdrawn_on_stop(self):
        stub = FakeStub()
        engine = FakeEngine(stub, wait=0.15)
        worker = RemoteWorker(
            config(), stub, engine, "synthetic-worker-token-at-least-32-characters"
        )
        claimed = []

        def do_claim(request, **kwargs):
            stub._record(kwargs)
            self.assertTrue(stub.availability[0].ready)
            self.assertEqual(request.instance_id, worker.instance_id)
            claimed.append(request)
            return claim()

        original_complete = stub.Complete

        def complete(request, **kwargs):
            response = original_complete(request, **kwargs)
            worker.stop.set()
            return response

        original_report = worker._report_availability

        def report(ready):
            original_report(ready)
            return 0.02

        stub.Claim = do_claim
        stub.Complete = complete
        with patch.object(worker, "_report_availability", report):
            worker.run_forever()
        self.assertEqual(len(claimed), 1)
        self.assertGreaterEqual(len(stub.availability), 4)
        self.assertTrue(all(r.ready for r in stub.availability[:-1]))
        self.assertFalse(stub.availability[-1].ready)
        self.assertTrue(
            all(r.instance_id == worker.instance_id for r in stub.availability)
        )

    def test_rejected_readiness_does_not_claim_work(self):
        stub = FakeStub()
        worker = RemoteWorker(
            config(), stub, None, "synthetic-worker-token-at-least-32-characters"
        )
        stub.ReportAvailability = lambda *a, **kw: pb.WorkerAvailabilityResponse(
            accepted=False, ttl_seconds=90
        )
        claims = []
        stub.Claim = lambda *a, **kw: claims.append(a)
        with patch.object(worker.stop, "wait", lambda _: worker.stop.set()):
            worker.run_forever()
        self.assertEqual(claims, [])

    def test_heartbeat_runs_while_inference_is_blocked_and_temp_is_removed(self):
        stub = FakeStub()
        engine = FakeEngine(stub, wait=0.6)
        RemoteWorker(
            config(), stub, engine, "synthetic-worker-token-at-least-32-characters"
        ).process(claim())
        self.assertGreaterEqual(len(stub.heartbeats), 2)
        self.assertEqual(len(stub.completed), 1)
        self.assertEqual(stub.completed[0].lease_token, "lease-one")
        self.assertEqual(stub.failed, [])
        self.assertFalse(engine.path.exists())
        self.assertFalse(engine.path.parent.exists())

    def test_lost_lease_prevents_complete_and_failure(self):
        stub = FakeStub()
        stub.accepted = False
        engine = FakeEngine(stub, wait=0.1)
        RemoteWorker(
            config(), stub, engine, "synthetic-worker-token-at-least-32-characters"
        ).process(claim())
        self.assertEqual(stub.completed, [])
        self.assertEqual(stub.failed, [])
        if engine.path:
            self.assertFalse(engine.path.exists())

    def test_temporary_heartbeat_failure_recovers_during_same_attempt(self):
        stub = FakeStub()
        original = stub.Heartbeat
        calls = []

        def heartbeat(request, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                stub.heartbeat_seen.set()
                raise Transient()
            return original(request, **kwargs)

        stub.Heartbeat = heartbeat
        engine = FakeEngine(stub, wait=0.6)
        worker = RemoteWorker(
            config(), stub, engine, "synthetic-worker-token-at-least-32-characters"
        )
        with self.assertLogs("whisper.remote_worker", level="WARNING"):
            self.assertTrue(worker.process(claim()))
        self.assertGreaterEqual(len(calls), 2)
        self.assertEqual(len(stub.completed), 1)
        self.assertEqual(stub.failed, [])

    def test_broker_disconnect_does_not_cancel_live_fenced_lease(self):
        stub = FakeStub()
        engine = FakeEngine(stub, wait=0.4)
        worker = RemoteWorker(
            config(broker_file="/synthetic"),
            stub,
            engine,
            "synthetic-worker-token-at-least-32-characters",
        )
        worker._broker_lost.set()
        self.assertTrue(worker.process(claim()))
        self.assertEqual(len(stub.completed), 1)

    def test_broker_disconnect_does_not_override_lease_rejection(self):
        stub = FakeStub()
        original = stub.Heartbeat

        def heartbeat(request, **kwargs):
            if stub.heartbeats:
                stub.accepted = False
            return original(request, **kwargs)

        stub.Heartbeat = heartbeat
        engine = FakeEngine(stub, wait=2)
        worker = RemoteWorker(
            config(broker_file="/synthetic"),
            stub,
            engine,
            "synthetic-worker-token-at-least-32-characters",
        )
        worker._broker_lost.set()
        self.assertFalse(worker.process(claim()))
        self.assertEqual(stub.completed, [])
        self.assertEqual(stub.failed, [])

    def test_repeated_temporary_heartbeat_errors_stop_at_lease_deadline(self):
        stub = FakeStub()
        calls = []

        def heartbeat(_request, **_kwargs):
            calls.append(1)
            stub.heartbeat_seen.set()
            raise Transient()

        stub.Heartbeat = heartbeat
        engine = FakeEngine(stub, wait=5)
        worker = RemoteWorker(
            config(), stub, engine, "synthetic-worker-token-at-least-32-characters"
        )
        start = time.monotonic()
        with self.assertLogs("whisper.remote_worker", level="WARNING"):
            self.assertFalse(worker.process(claim()))
        self.assertLess(time.monotonic() - start, 2)
        self.assertGreaterEqual(len(calls), 2)
        self.assertEqual(stub.completed, [])
        self.assertEqual(stub.failed, [])

    def test_completion_retries_same_payload_after_transient_rpc_error(self):
        stub = FakeStub()
        original = stub.Complete
        calls = []

        def complete(request, **kwargs):
            calls.append(request.SerializeToString())
            if len(calls) == 1:
                raise Transient()
            return original(request, **kwargs)

        stub.Complete = complete
        worker = RemoteWorker(
            config(),
            stub,
            FakeEngine(stub),
            "synthetic-worker-token-at-least-32-characters",
        )
        with self.assertLogs("whisper.remote_worker", level="WARNING"):
            self.assertTrue(worker.process(claim()))
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(len(stub.completed), 1)
        self.assertEqual(stub.failed, [])

    def test_ambiguous_completion_rejection_is_not_reported_as_success(self):
        stub = FakeStub()
        calls = []

        def complete(request, **kwargs):
            calls.append(request.SerializeToString())
            if len(calls) == 1:
                raise Transient()  # The server may have committed before the response was lost.
            return pb.WorkerAck(accepted=False)

        stub.Complete = complete
        worker = RemoteWorker(
            config(),
            stub,
            FakeEngine(stub),
            "synthetic-worker-token-at-least-32-characters",
        )
        with self.assertLogs("whisper.remote_worker", level="WARNING"):
            self.assertFalse(worker.process(claim()))
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(stub.failed, [])

    def test_completion_retries_stop_when_lease_expires(self):
        stub = FakeStub()
        calls = []

        def complete(_request, **kwargs):
            calls.append(kwargs["timeout"])
            raise Transient()

        def heartbeat(request, **kwargs):
            stub.heartbeat_seen.set()
            if calls:
                raise Transient()
            return pb.WorkerAck(accepted=True)

        stub.Complete = complete
        stub.Heartbeat = heartbeat
        worker = RemoteWorker(
            config(),
            stub,
            FakeEngine(stub),
            "synthetic-worker-token-at-least-32-characters",
        )
        with self.assertLogs("whisper.remote_worker", level="WARNING"):
            self.assertFalse(worker.process(claim()))
        self.assertGreaterEqual(len(calls), 2)
        self.assertTrue(all(timeout <= 1 / 3 for timeout in calls))
        self.assertEqual(stub.failed, [])

    def test_stalled_heartbeat_stops_inference_at_local_lease_deadline(self):
        stub = FakeStub()
        release = threading.Event()
        timed_out = []

        def heartbeat(_request, **kwargs):
            timed_out.append(kwargs["timeout"])
            stub.heartbeat_seen.set()
            release.wait(5)
            return pb.WorkerAck(accepted=True)

        stub.Heartbeat = heartbeat
        engine = FakeEngine(stub, wait=5)
        worker = RemoteWorker(
            config(), stub, engine, "synthetic-worker-token-at-least-32-characters"
        )
        start = time.monotonic()
        try:
            self.assertFalse(worker.process(claim()))
            self.assertLess(time.monotonic() - start, 3)
            self.assertLessEqual(timed_out[0], 1 / 3)
            self.assertFalse(engine.active.is_set())
            self.assertEqual(stub.completed, [])
            self.assertEqual(stub.failed, [])
        finally:
            release.set()

    def test_lease_reassigned_during_inference_discards_result(self):
        stub = FakeStub()
        original_heartbeat = stub.Heartbeat

        def heartbeat(request, **kwargs):
            if stub.heartbeats:
                stub.accepted = False
            return original_heartbeat(request, **kwargs)

        stub.Heartbeat = heartbeat
        engine = FakeEngine(stub, wait=5)
        RemoteWorker(
            config(), stub, engine, "synthetic-worker-token-at-least-32-characters"
        ).process(claim())
        self.assertGreaterEqual(len(stub.heartbeats), 2)
        self.assertEqual(stub.completed, [])
        self.assertEqual(stub.failed, [])
        self.assertFalse(engine.path.exists())

    def test_failure_is_retryable_without_exception_text(self):
        stub = FakeStub()
        engine = FakeEngine(stub, error=True)
        with self.assertLogs("whisper.remote_worker", level="INFO") as logs:
            RemoteWorker(
                config(), stub, engine, "synthetic-worker-token-at-least-32-characters"
            ).process(claim())
        self.assertEqual(len(stub.failed), 1)
        self.assertTrue(stub.failed[0].retryable)
        self.assertEqual(stub.failed[0].error_code, "inference_failed")
        self.assertNotIn("sensitive", " ".join(logs.output))
        self.assertNotIn(
            "synthetic-worker-token-at-least-32-characters", " ".join(logs.output)
        )
        self.assertFalse(engine.path.exists())

    def test_input_size_limit_and_truncation(self):
        for size in (8, 10, 300 * 1024 * 1024):
            with self.subTest(size=size):
                stub = FakeStub()
                engine = FakeEngine(stub)
                RemoteWorker(
                    config(),
                    stub,
                    engine,
                    "synthetic-worker-token-at-least-32-characters",
                ).process(claim(input_size=size))
                self.assertEqual(stub.completed, [])
                self.assertEqual(stub.failed[0].error_code, "invalid_input")
                self.assertFalse(stub.failed[0].retryable)

    def test_oversized_result_fails_without_sending_complete(self):
        stub = FakeStub()
        engine = FakeEngine(stub)
        with patch.object(
            engine,
            "transcribe",
            return_value=TranscriptionResult("x" * MAX_RESULT_BYTES, []),
        ):
            RemoteWorker(
                config(), stub, engine, "synthetic-worker-token-at-least-32-characters"
            ).process(claim())
        self.assertEqual(stub.completed, [])
        self.assertEqual(stub.failed[0].error_code, "invalid_input")
        self.assertFalse(stub.failed[0].retryable)

    def test_shutdown_during_inference_stops_without_acknowledging(self):
        stub = FakeStub()
        engine = FakeEngine(stub, wait=5)
        stop = threading.Event()
        worker = RemoteWorker(
            config(),
            stub,
            engine,
            "synthetic-worker-token-at-least-32-characters",
            stop,
        )
        thread = threading.Thread(target=worker.process, args=(claim(),))
        thread.start()
        self.assertTrue(engine.active.wait(1))
        stop.set()
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertEqual(stub.completed, [])
        self.assertEqual(stub.failed, [])
        self.assertFalse(engine.path.exists())

    def test_offline_coordinator_backoff(self):
        stop = threading.Event()
        stub = FakeStub()
        stub.ReportAvailability = lambda *args, **kwargs: (_ for _ in ()).throw(
            Offline()
        )
        delays = []

        def wait(delay):
            delays.append(delay)
            stop.set()

        with patch.object(stop, "wait", wait):
            RemoteWorker(
                config(),
                stub,
                None,
                "synthetic-worker-token-at-least-32-characters",
                stop,
            ).run_forever()
        self.assertEqual(len(delays), 1)
        self.assertGreaterEqual(delays[0], 1.6)
        self.assertLessEqual(delays[0], 2.4)

    def test_plaintext_only_loopback_and_tls_for_remote_workers(self):
        for endpoint in ("localhost:50055", "127.0.0.1:50055", "[::1]:50055"):
            Config(endpoint, "/test", "test")
        with self.assertRaises(ValueError):
            Config("100.64.0.1:50055", "/test", "test")
        Config("worker.example:443", "/test", "test", tls=True)
        for endpoint in (
            "user:pass@localhost:50055",
            "localhost:50055/path",
            "localhost",
            "localhost:0",
            "localhost:65536",
        ):
            with self.assertRaises(ValueError):
                Config(endpoint, "/test", "test")

    def test_worker_id_and_finite_limits(self):
        for worker_id in ("", "bad worker", "bad/worker", "я-worker", "x" * 129):
            with self.subTest(worker_id=worker_id):
                with self.assertRaises(ValueError):
                    Config("localhost:50055", "/test", worker_id)
        Config("localhost:50055", "/test", "mac.local:cpu-1_uuid")
        for name in (
            "poll_interval",
            "rpc_timeout",
            "download_timeout",
            "shutdown_grace",
            "max_input_bytes",
        ):
            for value in (0, -1, float("nan"), float("inf")):
                with self.subTest(name=name, value=value):
                    with self.assertRaises(ValueError):
                        config(**{name: value})
        with patch.dict(
            "os.environ", {"REMOTE_WORKER_TOKEN_FILE": "/test"}, clear=True
        ):
            with patch(
                "whisper.remote_worker.socket.gethostname",
                return_value="my host/invalid" * 20,
            ):
                self.assertRegex(
                    Config.from_env().worker_id, r"^[A-Za-z0-9_.:-]{1,128}$"
                )

    def test_token_file_validation(self):
        with tempfile.TemporaryDirectory() as temp:
            path = pathlib.Path(temp) / "token"
            for value in (b"", b"bad\nembedded", b"x" * 31, b"x" * 513, b"x" * 4097):
                path.write_bytes(value)
                with self.assertRaises(ValueError):
                    read_token(str(path))
            path.write_bytes(b"synthetic-worker-token-at-least-32-characters\n")
            self.assertEqual(
                read_token(str(path)), "synthetic-worker-token-at-least-32-characters"
            )


if __name__ == "__main__":
    unittest.main()
