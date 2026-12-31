import os
from tempfile import TemporaryDirectory
from unittest import TestCase

from pfs.ga.pfsspec.stellar.tempfit import ModelGridTempFit, FluxCorr, ExtinctionModel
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

    def test_guess_bounds(self):
        config = GAPipelineConfig()
        self.assertIsNone(config.tempfit.T_eff_guess_bounds)
        self.assertEqual([ -100, 100 ], config.tempfit.RV_guess_bounds)

        # Write to a file and read it back, None must be kept
        config.load(dict(tempfit=dict(T_eff_guess_bounds=[ -250, 500 ], RV_guess_bounds=None)), ignore_collisions=True)
        with TemporaryDirectory() as dir:
            filename = os.path.join(dir, 'pfsStar.yaml')
            config.save(filename)
            config = GAPipelineConfig()
            config.load(filename, ignore_collisions=True)
        self.assertEqual([ -250, 500 ], config.tempfit.T_eff_guess_bounds)
        self.assertIsNone(config.tempfit.RV_guess_bounds)

    def test_tempfit_args(self):
        # The arguments are copied one by one to the variables of the template fit, make sure that
        # the parameter settings are all there, both the default and the overridden ones
        class DummyGrid():
            def enumerate_axes(self):
                return [ (i, p, None) for i, p in enumerate([ 'M_H', 'T_eff', 'log_g', 'a_M', 'C' ]) ]

        def init_tempfit(config):
            tempfit = ModelGridTempFit(correction_model=FluxCorr(), extinction_model=ExtinctionModel())
            tempfit.template_grids = { 'b': DummyGrid() }
            tempfit.init_from_args(None, None, config.tempfit_args)
            tempfit.correction_model.init_from_args(None, None, config.correction_model_args)
            return tempfit

        config = TempFitConfig()
        config.load(dict(correction_model_args=dict(flux_corr_degree=dict(b=10, m=15, r=10, n=10))), ignore_collisions=True)
        for overrides in [ {}, dict(T_eff_scale=50, C_scale=0.2, ebv_scale=0.01, rv_scale=2.0, a_M=[ -0.5, 0.5 ]) ]:
            config.load(dict(tempfit_args=overrides), ignore_collisions=True)
            tempfit = init_tempfit(config)
            args = config.tempfit_args

            for p in [ 'M_H', 'T_eff', 'log_g', 'a_M', 'C', 'ebv' ]:
                self.assertEqual(args[f'{p}_scale'], tempfit.params_scale[p])
                self.assertEqual(args[p], list(tempfit.params_bounds[p]))
                self.assertEqual(args[p], [ tempfit.params_priors[p].min, tempfit.params_priors[p].max ])

            self.assertEqual(args['rv_scale'], tempfit.rv_scale)
            self.assertEqual(args['rv_step'], tempfit.rv_step)
            self.assertEqual(args['rv'], tempfit.rv_bounds)

            for arm in config.fit_arms:
                self.assertEqual(config.correction_model_args['flux_corr_degree'][arm],
                                 tempfit.correction_model.get_flux_corr_degree(arm))
