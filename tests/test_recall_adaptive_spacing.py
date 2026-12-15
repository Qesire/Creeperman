import unittest

from creeperman.recall_adaptive_spacing import AdaptiveSpacing


class TestAdaptiveSpacing(unittest.TestCase):
    def setUp(self):
        self.g = AdaptiveSpacing()

    def train(self, count=32, stages=('metadata', 'ocr'), slots=12):
        for n in range(count):
            k = stages[n % len(stages)]
            self.g.started(k, slots)
            self.g.finished(k, slots, True, n * .5)

    def test_clocks(self):
        self.train()
        self.assertEqual(self.g.spacing('metadata'), 0.)
        self.assertEqual(self.g.spacing('ocr'), .280)
        self.g.started('metadata', 12)
        self.assertEqual(self.g.spacing('metadata'), .280)

    def test_two_stages_required(self):
        self.train(stages=('ocr',))
        self.assertEqual(self.g.spacing('metadata'), .280)

    def test_pressure(self):
        self.train()
        self.g.started('ocr', 7)
        self.assertEqual(self.g.spacing('metadata'), .280)

    def test_loss_and_cooldown(self):
        self.train()
        self.g.finished('metadata', 16, False, 16.)
        self.assertEqual(self.g.spacing('metadata'), .180)
        self.g.finished('ocr', 12, False, 17.)
        self.assertEqual(self.g.spacing('metadata'), .280)
        for n in range(28):
            self.g.finished(('metadata','ocr')[n % 2], 14, True, 18. + n / 10)
        self.assertEqual(self.g.spacing('metadata'), .280)
