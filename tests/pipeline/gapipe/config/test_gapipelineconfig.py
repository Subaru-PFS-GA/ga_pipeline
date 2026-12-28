import os
from tempfile import TemporaryDirectory
from unittest import TestCase

from pfs.ga.pipeline.gapipe.config import *
from .configs import *

class TestGAPipelineConfig(TestCase):
    def test_init(self):
        config = GAPipelineConfig()

    def test_save(self):
        config = GAPipelineConfig()
        config.save('./tmp/test/pfsStar.yaml')
        config.save('./tmp/test/pfsStar.json')

    def test_load(self):
        config = GAPipelineConfig()
        config.load('./data/test/pfsStar.yaml', ignore_collisions=True)

        self.assertIsInstance(config.target, GATargetConfig)
        self.assertIsInstance(config.target.identity, GAObjectIdentityConfig)
        self.assertIsInstance(config.target.observations, GAObjectObservationsConfig)
        self.assertIsInstance(config.tempfit, TempFitConfig)
        self.assertIsInstance(config.coadd, CoaddConfig)
        self.assertIsInstance(config.chemfit, ChemfitConfig)

    def test_flux_corr_degree(self):
        def load(*degrees):
            config = GAPipelineConfig()
            for degree in degrees:
                config.load(dict(tempfit=dict(correction_model_args=dict(flux_corr_degree=degree))), ignore_collisions=True)

            # Write to a file and read it back, the same way as configure and run do
            with TemporaryDirectory() as dir:
                filename = os.path.join(dir, 'pfsStar.yaml')
                config.save(filename)
                config = GAPipelineConfig()
                config.load(filename, ignore_collisions=True)
            return config.tempfit.correction_model_args['flux_corr_degree']

        # Single value for all arms or a value for each arm
        self.assertEqual(10, load(10))
        self.assertEqual(dict(b=10, m=15), load(dict(b=10, m=15)))

        # Later config files override the earlier ones, arm by arm if both have a value for each arm
        self.assertEqual(dict(b=10, m=15), load(10, dict(b=10, m=15)))
        self.assertEqual(dict(b=10, m=12), load(dict(b=10, m=15), dict(m=12)))
        self.assertEqual(10, load(dict(b=10, m=15), 10))
