import os
from unittest import TestCase

from pfs.datamodel import *
from pfs.ga.pfsspec.survey.pfs import PfsGen3Repo, PfsGen3ButlerConfig
from pfs.ga.pfsspec.survey.repo import ButlerRepo, FileSystemRepo
from pfs.ga.pipeline.repo import GAPipeWorkdirConfig, PfsGen3FileSystemConfig, PfsGAFileSystemConfig
from pfs.ga.pipeline.gapipe import GAPipeline, GAPipelineTrace
from pfs.ga.pipeline.gapipe.config import GAPipelineConfig
from pfs.ga.pipeline.gapipe.steps import *
from pipeline.gapipe.config.configs import *

class TestGAPipeline(TestCase):
    def get_test_config(self):
        config = GAPipelineConfig()
        config.load(TEST_CONFIG_S25A_April2026_10092, ignore_collisions=True)

        workdir = os.path.expandvars(os.path.join('./tmp/test/work', f'{config.target.identity.objId:016x}'))

        config.workdir = workdir
        config.logdir = os.path.join(workdir, 'log')
        config.figdir = os.path.join(workdir, 'fig')
        config.outdir = workdir
           
        return config
    
    def get_test_repo(self, config):
        # return PfsGen3FileSystemRepo(GAPipeWorkdirConfig)

        config_repo =  PfsGen3Repo(
            repo_type = ButlerRepo,
            config = PfsGen3ButlerConfig
        )

        input_repo =  PfsGen3Repo(
            repo_type = ButlerRepo,
            config = PfsGen3ButlerConfig
        )

        work_repo = PfsGen3Repo(
            repo_type = FileSystemRepo,
            config = GAPipeWorkdirConfig
        )
        # work_repo.set_variable('datadir', config.outdir)
        work_repo.set_variable('garundir', config.garundir)
        work_repo.filters.garun.parse([ config.garun ])
        work_repo.defaults.garun = config.garun

        output_repo = PfsGen3Repo(
            repo_type = FileSystemRepo,
            config = PfsGAFileSystemConfig
        )
        # output_repo.set_variable('datadir', config.outdir)
        output_repo.set_variable('garundir', config.garundir)
        output_repo.filters.garun.parse([ config.garun ])
        output_repo.defaults.garun = config.garun

        return config_repo, input_repo, work_repo, output_repo
        
    def create_test_pipeline(self, config, config_repo, input_repo, work_repo, output_repo):
        trace = GAPipelineTrace(config.figdir)
        pipeline = GAPipeline(
            config=config,
            trace=trace,
            config_repo=config_repo,
            input_repo=input_repo,
            work_repo=work_repo,
            output_repo=output_repo
        )
        return pipeline

    # TODO: these have been moved to the script from the pipeline
    #       modify tests accordingly

    # def test_start_stop_logging(self):
    #     config = self.get_test_config()
    #     input_repo, work_repo = self.get_test_repo(config)
    #     pipeline = self.create_test_pipeline(config, input_repo, work_repo)

    #     pipeline._Pipeline__start_logging()
    #     pipeline._Pipeline__stop_logging()

    #     self.assertTrue(os.path.isfile(pipeline._Pipeline__logfile))
    #     os.remove(pipeline._Pipeline__logfile)

    def test_start_stop_tracing(self):
        config = self.get_test_config()
        config_repo, input_repo, work_repo, output_repo = self.get_test_repo(config)
        pipeline = self.create_test_pipeline(config, config_repo, input_repo, work_repo, output_repo)

        pipeline._Pipeline__start_tracing()
        pipeline._Pipeline__stop_tracing()

    def test_steps(self):
        config = self.get_test_config()
        config_repo, input_repo, work_repo, output_repo = self.get_test_repo(config)
        pipeline = self.create_test_pipeline(config, config_repo, input_repo, work_repo, output_repo)
        pipeline.reset()

        pipeline._Pipeline__start_tracing()
        state = pipeline.create_state()
        context = pipeline.create_context(state=state, trace=pipeline._Pipeline__trace)

        ValidateStep().run(context)
        InitStep().run(context)
        LoadStep().run(context)
        LoadStep().validate(context)
        TempFitStep().init(context)
        TempFitStep().load(context)
        TempFitStep().validate_data(context)
        TempFitStep().preprocess(context)
        TempFitStep().guess(context)
        TempFitStep().run(context)
        TempFitStep().calculate_error(context)
        TempFitStep().calculate_covariance(context)
        TempFitStep().finish(context)
        TempFitStep().map_log_L(context)
        TempFitStep().cleanup(context)
        CoaddStep().init(context)
        CoaddStep().run(context)
        CoaddStep().cleanup(context)
        # ChemFitStep().init(context)
        # ChemFitStep().run(context)
        # ChemFitStep().cleanup(context)
        SaveStep().run(context)
        CleanupStep().run(context)

        pipeline._Pipeline__stop_tracing()

        self.assertEqual(2, len(pipeline.product_cache[PfsSingle]))


    def test_normalize_wave_interval(self):
        config = self.get_test_config()
        config_repo, input_repo, work_repo, output_repo = self.get_test_repo(config)
        pipeline = self.create_test_pipeline(config, config_repo, input_repo, work_repo, output_repo)

        intervals = {
            'obs': [[4000, 5000], [6000, 7000]],
            'rest': [[3500, 4500], [5500, 6500]]
        }
        rv = 300  # km/s

        obs_intervals = pipeline.normalize_wave_intervals(intervals, frame='obs', rv=rv)
        self.assertEqual(obs_intervals, intervals['obs'])
        self.assertEqual(len(obs_intervals), 2)

        rest_intervals = pipeline.normalize_wave_intervals(intervals, frame='rest', rv=rv)
        self.assertEqual(len(rest_intervals), 2)

        both_intervals = pipeline.normalize_wave_intervals(intervals, frame='both', rv=rv)
        self.assertEqual(len(both_intervals), 4)