import unittest

from vpa_validator.quantities import Resources


class ResourcesTest(unittest.TestCase):
    def test_arithmetic_and_fits(self) -> None:
        total = Resources(1_000, 512) + Resources(250, 256)
        self.assertEqual(total, Resources(1_250, 768))
        self.assertTrue(total.fits(Resources(1_250, 768)))
        self.assertFalse(total.fits(Resources(1_249, 768)))

    def test_clamp(self) -> None:
        target = Resources(10_000, 20_000).clamp(Resources(100, 128), Resources(2_000, 4_096))
        self.assertEqual(target, Resources(2_000, 4_096))
        low = Resources(1, 1).clamp(Resources(100, 128), Resources(2_000, 4_096))
        self.assertEqual(low, Resources(100, 128))

    def test_scale_and_dict_round_trip(self) -> None:
        scaled = Resources(1_800, 2_048).scaled(125, 100)
        self.assertEqual(scaled, Resources(2_250, 2_560))
        data = Resources(640, 1_536).to_dict()
        self.assertEqual(Resources.from_dict(data), Resources(640, 1_536))

    def test_rejects_negative(self) -> None:
        with self.assertRaises(ValueError):
            Resources(-1, 0)


if __name__ == "__main__":
    unittest.main()
