import os
from tempfile import TemporaryDirectory
from unittest import TestCase
from zipfile import ZipFile

from pfs.ga.pipeline.common import Pipeline, PipelineConfig, PipelineStep, PipelineStepResults, PipelineTrace
from pfs.ga.pipeline.gapipe.config import GAPipelineConfig

class PlotStep(PipelineStep):
    def run(self, context):
        context.trace.get_diagram_page('test').add_axes((0, 0, 0)).plot([1, 2])
        context.trace.flush_figures()
        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    def fail(self, context):
        raise context.pipeline.error

class PlotPipeline(Pipeline):
    error = None

    def create_steps(self):
        steps = [ dict(type=PlotStep, name='plot', func=PlotStep.run, critical=True) ]
        if self.error is not None:
            steps.append(dict(type=PlotStep, name='fail', func=PlotStep.fail, critical=True))
        return steps

class TestPipelineFigures(TestCase):

    def setUp(self):
        tempdir = TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        self.figdir = tempdir.name

    def create_pipeline(self, figure_output, error=None):
        trace = PipelineTrace(figdir=self.figdir)
        trace.figure_output = figure_output
        pipeline = PlotPipeline(config=PipelineConfig(), trace=trace)
        pipeline.error = error
        return pipeline

    def assert_archive(self):
        self.assertEqual(['figures.zip'], os.listdir(self.figdir))
        with ZipFile(os.path.join(self.figdir, 'figures.zip')) as zip:
            self.assertEqual(['test.png'], zip.namelist())

    def test_files(self):
        self.create_pipeline('files').execute()
        self.assertEqual(['test.png'], os.listdir(self.figdir))

    def test_memory(self):
        pipeline = self.create_pipeline('memory')
        pipeline.execute()
        self.assertEqual([], os.listdir(self.figdir))
        self.assertEqual(['test.png'], list(pipeline.trace.figure_buffer.files))

    def test_zip(self):
        pipeline = self.create_pipeline('zip')
        with pipeline.trace.figure_buffer.open('previous.png') as f:
            f.write(b'left over from another run')
        pipeline.execute()
        self.assert_archive()

    def test_zip_failed_step(self):
        self.create_pipeline('zip', error=ValueError()).execute()
        self.assert_archive()

    def test_zip_interrupted(self):
        with self.assertRaises(KeyboardInterrupt):
            self.create_pipeline('zip', error=KeyboardInterrupt()).execute()
        self.assert_archive()

    def test_zip_cannot_save(self):
        # Failing to write the archive must not break the pipeline
        pipeline = self.create_pipeline('zip')
        os.mkdir(os.path.join(self.figdir, 'figures.zip'))
        pipeline.execute()
        self.assertEqual(['figures.zip'], os.listdir(self.figdir))

    def test_config(self):
        # Python template -> yaml -> config
        self.assertEqual('files', GAPipelineConfig().trace_args['figure_output'])

        path = os.path.join(self.figdir, 'config.yaml')
        GAPipelineConfig.from_dict(dict(trace_args=dict(figure_output='zip')), ignore_collisions=True).save(path)
        self.assertEqual('zip', GAPipelineConfig.from_file(path, ignore_collisions=True).trace_args['figure_output'])
