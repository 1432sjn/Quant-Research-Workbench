import threading

from v4app.jobs import Jobs
from v4app.store import Store


def test_five_workers_queue_cancel_and_failure_release(tmp_path):
    store = Store(tmp_path)
    jobs = Jobs(store)
    release = [threading.Event() for _ in range(5)]
    started = [threading.Event() for _ in range(5)]
    next_started = threading.Event()
    cancelled_started = threading.Event()

    def blocking(index):
        def task(check, progress, jid):
            started[index].set()
            assert release[index].wait(10)
            if index == 0:
                raise ValueError('expected failure')
            return index
        return task

    try:
        first = [jobs.start(str(i), blocking(i)) for i in range(5)]
        assert all(e.wait(5) for e in started)
        queued = jobs.start('sixth', lambda *args: next_started.set())
        cancelled = jobs.start('seventh', lambda *args: cancelled_started.set())
        assert store.get('jobs', queued['id'])['status'] == 'queued'
        assert store.get('jobs', cancelled['id'])['status'] == 'queued'
        assert sum(j['status'] == 'running' for j in store.listing('jobs')) == 5
        assert jobs.cancel(cancelled['id'])['status'] == 'cancelled'
        assert not next_started.is_set()
        release[0].set()
        assert next_started.wait(5)
        assert store.get('jobs', first[0]['id'])['status'] == 'failed'
    finally:
        for event in release:
            event.set()
        jobs.pool.shutdown(wait=True)
    assert not cancelled_started.is_set()
    assert store.get('jobs', cancelled['id'])['status'] == 'cancelled'
    assert store.get('jobs', queued['id'])['status'] == 'completed'
    assert not jobs.flags
