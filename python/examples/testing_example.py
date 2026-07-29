"""
Example showing how to test workers without Redis.

In Ruby::

    require 'sidekiq/testing'
    Sidekiq::Testing.fake!
    HardWorker.perform_async(1)
    assert_equal 1, HardWorker.jobs.size
    HardWorker.drain

In Python::

    from sidekiq.testing import TestMode
    with TestMode.fake():
        my_job.perform_async(1)
        assert len(TestMode.jobs_for(my_job)) == 1
        TestMode.drain(my_job)
"""

from sidekiq import Sidekiq
from sidekiq.testing import TestMode

app = Sidekiq()

results = []


@app.worker(queue="default")
def add_numbers(a, b):
    result = a + b
    results.append(result)
    return result


def test_fake_mode():
    """Jobs are captured in memory, not sent to Redis."""
    with TestMode.fake(app):
        add_numbers.perform_async(1, 2)
        add_numbers.perform_async(3, 4)

        jobs = TestMode.jobs_for(add_numbers)
        assert len(jobs) == 2
        assert jobs[0]["args"] == [1, 2]
        assert jobs[1]["args"] == [3, 4]

        TestMode.clear(add_numbers)
        assert len(TestMode.jobs_for(add_numbers)) == 0

    print("PASS: test_fake_mode")


def test_inline_mode():
    """Jobs execute immediately upon enqueue."""
    results.clear()

    with TestMode.inline(app):
        add_numbers.perform_async(10, 20)
        assert 30 in results

    print("PASS: test_inline_mode")


def test_drain():
    """Drain executes all captured jobs."""
    results.clear()

    with TestMode.fake(app):
        add_numbers.perform_async(5, 5)
        add_numbers.perform_async(6, 6)
        assert len(results) == 0

        TestMode.drain(add_numbers)
        assert 10 in results
        assert 12 in results
        assert len(TestMode.jobs_for(add_numbers)) == 0

    print("PASS: test_drain")


if __name__ == "__main__":
    test_fake_mode()
    test_inline_mode()
    test_drain()
    print("\nAll tests passed!")
