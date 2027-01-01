import numpy as np

from pfs.ga.pfsspec.core.plotting import SpectrumPlotOptions
from pfs.ga.pfsspec.core.util.args import *
from pfs.ga.pfsspec.core import Trace, SpectrumTrace

from ..common import PipelineTrace

class GAPipelineTrace(PipelineTrace, SpectrumTrace):

    # Ranges of the parameters on the corner plot, either a fixed range as a tuple, the half width of a
    # window around the best fit value, or None for the entire range allowed in the fit. These are the same
    # for all stars, so the size of the ellipses shows how good the fit is.
    PARAM_RANGES = {
        'M_H': (-5.0, 0.5),
        'T_eff': 250.0,
        'log_g': (0.0, 5.0),
        'a_M': (-0.8, 1.2),
        'C': (-0.4, 0.4),
        'ebv': None,
        'v_los': 10.0,
    }

    def __init__(self,
                 figdir='.',
                 logdir='.',
                 plot_inline=False, 
                 plot_level=Trace.PLOT_LEVEL_INFO, 
                 log_level=Trace.LOG_LEVEL_INFO,
                 id=None):

        PipelineTrace.__init__(self,
            figdir=figdir, logdir=logdir,
            plot_inline=plot_inline, 
            plot_level=plot_level,
            log_level=log_level)

        SpectrumTrace.__init__(self)

        self.__id = id                          # Identity represented as string
        
        self.plot_exposures = None              # Plot the input spectra, each exposure separately
        self.plot_exposures_spec = {}
        self.plot_tempfit = None                  # Plot the best fit template and residuals after TempFit, each exposure separately
        self.plot_tempfit_spec = {}
        self.plot_coadd = None                  # Plot the best fit template and residuals after Coadd
        self.plot_coadd_spec = {}
        self.plot_merged = None
        self.plot_merged_spec = {}
        self.plot_normed = None
        self.plot_normed_spec = {}
        self.plot_chemfit = None
        self.plot_chemfit_spec = {}


    def reset(self):
        super().reset()

    def update(self, figdir=None, logdir=None, id=None):
        super().update(figdir=figdir, logdir=logdir)
        
        self.__id = id if id is not None else self.__id

    #region Properties

    def __get_id(self):
        return self.__id
    
    def __set_id(self, value):
        self.__id = value

    id = property(__get_id, __set_id)

    #endregion

    def add_args(self, parser):
        super().add_args(parser)
    
    def init_from_args(self, script, args):
        PipelineTrace.init_from_args(self, script, None, args)
        SpectrumTrace.init_from_args(self, script, None, args)

        self.plot_exposures = get_arg('plot_exposures', self.plot_exposures, args)
        self.plot_exposures_spec = get_arg('plot_exposures_spec', self.plot_exposures_spec, args)
        self.plot_tempfit = get_arg('plot_tempfit', self.plot_tempfit, args)
        self.plot_tempfit_spec = get_arg('plot_tempfit_spec', self.plot_tempfit_spec, args)
        self.plot_coadd = get_arg('plot_coadd', self.plot_coadd, args)
        self.plot_coadd_spec = get_arg('plot_coadd_spec', self.plot_coadd_spec, args)
        self.plot_merged = get_arg('plot_merged', self.plot_merged, args)
        self.plot_merged_spec = get_arg('plot_merged_spec', self.plot_merged_spec, args)
        self.plot_normed = get_arg('plot_normed', self.plot_normed, args)
        self.plot_normed_spec = get_arg('plot_normed_spec', self.plot_normed_spec, args)
        self.plot_chemfit = get_arg('plot_chemfit', self.plot_chemfit, args)
        self.plot_chemfit_spec = get_arg('plot_chemfit_spec', self.plot_chemfit_spec, args)

    def on_load(self, spectra):
        """Fired when the individual exposures are read from the pfsSingle files."""

        if self.plot_exposures is None and self.plot_level >= Trace.PLOT_LEVEL_DEBUG \
            or self.plot_exposures:

            for key, options in self.plot_exposures_spec.items():
                self._plot_spectra(key, spectra,
                                   title='Tempfit input spectra - {id}',
                                   options=SpectrumPlotOptions(**options),
                                   nrows=5, ncols=1,
                                   page_options=dict(
                                       page_size=(8.0, 11.0),
                                       margins=(0.7, 0.5, 1.0, 0.5),
                                       gutters=(1.0, 1.0),
                                   ))
                
            self.flush_figures()
            
    def on_tempfit_finish_fit(self, spectra, mask_bits=None):
        """
        Fired when the template fitting is finished. The pixels flagged with `mask_bits`, i.e. those
        excluded from the fit, are plotted in gray.
        """

        if self.plot_tempfit is None and self.plot_level >= Trace.PLOT_LEVEL_DEBUG \
            or self.plot_tempfit:

            # Plot the final results based on the configuration settings
            for key, options in self.plot_tempfit_spec.items():
                self._plot_spectra(key, spectra,
                                   title='Template fitted spectra - {id}',
                                   options=SpectrumPlotOptions(**{ 'mask_bits': mask_bits, **options }),
                                   nrows=6, ncols=1,
                                   page_options=dict(
                                       page_size=(8.0, 11.0),
                                       margins=(0.7, 0.5, 1.0, 0.5),
                                       gutters=(1.0, 1.0),
                                   ))
            
            self.flush_figures()

    def on_coadd_finish_stack(self, spectra):
        """Fired when the coadding of spectra is finished."""

        if self.plot_coadd is None and self.plot_level >= Trace.PLOT_LEVEL_INFO \
            or self.plot_coadd:

            # Plot the final results based on the configuration settings
            for key, options in self.plot_coadd_spec.items():
                self._plot_spectra(key, spectra,
                                   title='Coadded spectrum - {id}',
                                   options=SpectrumPlotOptions(**options),
                                   nrows=1, ncols=1)
            
            self.flush_figures()

    def on_coadd_finish_merge(self, spectrum):
        """Fired when merging coadded spectra is finished."""

        if self.plot_merged is None and self.plot_level >= Trace.PLOT_LEVEL_INFO \
            or self.plot_merged:

            # Plot the final results based on the configuration settings
            for key, options in self.plot_merged_spec.items():
                self._plot_spectrum(
                    key, 
                    arm='all',
                    spectrum=spectrum,
                    title='Merged spectrum - {id}',
                    options=SpectrumPlotOptions(**options),
                    nrows=1, ncols=1
                )
            
            self.flush_figures()

    def on_chemfit_start(self, spectra):
        """Fired before chemfit is started"""

        if self.plot_normed is None and self.plot_level >= Trace.PLOT_LEVEL_INFO \
            or self.plot_normed:

            # Plot the normalized spectra before the chemfit step
            for key, options in self.plot_normed_spec.items():
                self._plot_spectra(key, spectra,
                                    title='Normalized spectrum - {id}',
                                    options=SpectrumPlotOptions(**options),
                                    nrows=1, ncols=1)
            
            self.flush_figures()

    def on_chemfit_finish(self, spectra):
        """Fired when the chemfit step is finished."""
        if self.plot_chemfit is None and self.plot_level >= Trace.PLOT_LEVEL_INFO \
            or self.plot_chemfit:

            # Plot chemfit results
            for key, options in self.plot_chemfit_spec.items():
                self._plot_spectra(key, spectra,
                                    title='Chemfit spectrum - {id}',
                                    options=SpectrumPlotOptions(**options),
                                    nrows=1, ncols=1)
            
            self.flush_figures()