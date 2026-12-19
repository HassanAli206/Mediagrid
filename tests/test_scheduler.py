import unittest

from backend.scheduler import choose


def worker(name, cpu, cores=2, free=500):
    return {"id": name, "cores": cores, "cpu": cpu, "memory_free": free, "memory_total": 1000}


class SchedulingTest(unittest.TestCase):
    def test_round_robin_wraps_and_skips_missing_cursor(self):
        pool = [worker("a", .1), worker("c", .7)]
        for last, expected in [(None,"a"), ("a","c"), ("b","c"), ("c","a")]:
            self.assertEqual(choose(pool, "round-robin", last)[0]["worker"], expected)

    def test_headroom_uses_capacity_and_memory(self):
        pool = [worker("a", .9, 4, 900), worker("b", .1, 2, 800)]
        selected, snapshot = choose(pool, "resource-aware", "b")
        self.assertEqual(selected["worker"], "b")
        self.assertAlmostEqual(selected["score"], .5*(1.8/4)+.3*.8+.2)
        self.assertEqual(len(snapshot), 2)

    def test_equal_scores_rotate(self):
        pool = [worker("a", .5), worker("b", .5)]
        self.assertEqual(choose(pool, "resource-aware", "a")[0]["worker"], "b")
