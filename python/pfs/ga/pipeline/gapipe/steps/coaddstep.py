import numpy as np
from types import SimpleNamespace


from pfs.ga.pfsspec.survey.pfs.datamodel import *
from pfs.ga.pfsspec.survey.pfs.utils import merge_observations
from pfs.ga.pfsspec.core import Physics
from pfs.ga.pfsspec.core.obsmod.resampling import Binning, RESAMPLERS
from pfs.ga.pfsspec.core.obsmod.psf import GaussPsf, PcaPsf
from pfs.ga.pfsspec.core.obsmod.stacking import SpectrumStacker, SpectrumStackerTrace
from pfs.ga.pfsspec.core.obsmod.stacking import SpectrumMerger, SpectrumMergerTrace
from pfs.ga.pfsspec.stellar.grid import ModelGrid
from pfs.ga.pfsspec.stellar.tempfit import (
    TempFit, ModelGridTempFit,
    ModelGridTempFitTrace,
    ModelGridTempFitResults,
    CORRECTION_MODELS
)
from pfs.ga.pfsspec.survey.pfs import PfsStellarSpectrum
from pfs.ga.pfsspec.survey.pfs.utils import *

from ...common import PipelineError, PipelineStep, PipelineStepResults

from ...setup_logger import logger

class CoaddStep(PipelineStep):
    def __init__(self, name=None):
        super().__init__(name)

    def init(self, context):
        if not context.config.run_tempfit:
            logger.info('Spectrum stacking required RV fitting which is disabled, skipping step.')
            return PipelineStepResults(success=True, skip_remaining=True, skip_substeps=True)
        elif not context.config.run_coadd:
            logger.info('Spectrum stacking is disabled, skipping step.')
            return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=True)
            
        # We can only coadd arms that have been used for RV fitting. An arm can be left out of the
        # fit entirely if there is no signal in any of the exposures.
        pp_spec = context.state.tempfit_state.pp_spec
        context.state.coadd_arms = [ arm for arm in context.config.coadd.coadd_arms
                                     if arm in pp_spec and any(s is not None for s in pp_spec[arm]) ]

        if len(context.state.coadd_arms) < len(context.config.coadd.coadd_arms):
            logger.warning('Not all arms required for co-adding are available from tempfit.')

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    #region Coadd

    def run(self, context):       
        input_spectra = { arm: context.state.tempfit_spectra[arm] for arm in context.state.coadd_arms }

        # Figure out the bit mask for the flags
        context.state.coadd_mask_bits_no_data = context.pipeline.get_mask_bits(
            input_spectra,
            [ context.config.coadd.mask_flag_no_data ]
        )
        context.state.coadd_mask_bits_exclude = context.pipeline.get_mask_bits(
            input_spectra,
            context.config.coadd.mask_flags_exclude
        )

        # Reset some mask bits before coadding so that they don't affect the coadd
        for arm in input_spectra:
            for spec in input_spectra[arm]:
                if spec is not None:
                    spec.reset_mask(mask_bits=context.state.tempfit_mask_bits_exclude)
                    spec.reset_mask(mask_bits=context.state.coadd_mask_bits_no_data)
            
        # Stack the exposures for each arm separately
        coadd_spectra = self.__coadd_spectra(
            context,
            input_spectra,
            context.state.coadd_mask_bits_no_data,
            context.state.coadd_mask_bits_exclude
        )

        # Fit the stacked spectra with the same model as used for tempfit,
        # to get the best-fit parameters and continuum
        coadd_spectra = self.__fit_coadd_spectra(context, coadd_spectra)

        # Combine the single arm spectra into a single spectrum
        merged_spectrum = self.__merge_spectra(
            context,
            coadd_spectra,
            context.state.coadd_mask_bits_no_data,
            context.state.coadd_mask_bits_exclude
        )
        
        context.state.coadd_input_spectra = input_spectra
        context.state.coadd_results = SimpleNamespace(
            coadd_spectra = coadd_spectra,
            merged_spectrum = merged_spectrum,
        )
        
        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    def __coadd_spectra(self, context, input_spectra, no_data_bit, exclude_bits):
        # Initialize the stacker algorithm for each arm separately
        stackers = {}
        for arm in context.state.coadd_arms:
            if arm in input_spectra:
                stackers[arm] = self.__init_stacker(
                    context,
                    arm,
                    no_data_bit=no_data_bit,
                    exclude_bits=exclude_bits)

        # TODO: when working with pfsMerged files, verify that errors are properly taken into account
        #       and correct weighting with the errors is done by the stacker

        # Generate the stacked spectra. Exposures that were left out of the template fit have no flux
        # correction, so they cannot be stacked. They are kept in the list of observations.
        pp_spec = context.state.tempfit_state.pp_spec
        coadd_spectra = {}
        for arm, stacker in stackers.items():
            fitted_spectra = [ s for ei, s in enumerate(input_spectra[arm]) if pp_spec[arm][ei] is not None ]
            logger.info(f'Stacking {len(fitted_spectra)} exposures out of {len(input_spectra[arm])} in arm {arm}.')
            spec = stacker.stack(fitted_spectra)
            coadd_spectra[arm] = [spec]

        context.state.coadd_stackers = stackers

        return coadd_spectra

    def __fit_coadd_spectra(self, context, coadd_spectra):

        # TODO: add option to keep parameters taken from the original fit
        #       and only update the flux correction

        # Evaluate the best fit model, continuum, etc that might be interesting
        tempfit = context.state.tempfit
        tempfit.reset()

        # There is only a single spectrum in each arm, so there are no relative flux scales
        tempfit.amplitude_per_exp = False

        tempfit_state = tempfit.init_state(
            coadd_spectra,
            rv_fixed=context.state.tempfit_state.rv_fixed,
            params_fixed=context.state.tempfit_state.params_fixed,
            fluxes=context.state.tempfit_fluxes)

        # Copy best fit parameters from likelihood stacking results        
        tempfit_state.rv_fit = context.state.tempfit_results.rv_fit
        tempfit_state.params_fit = context.state.tempfit_results.params_fit.copy()
        tempfit_state.a_fit = context.state.tempfit_results.a_fit
        tempfit_state.flux_scale = context.state.tempfit_results.flux_scale
        tempfit_state.flux_scale_err = context.state.tempfit_results.flux_scale_err
        
        # Initialize the correction models and extinction curves to match
        # the wavelength grid of the coadded spectra
        tempfit.init_correction_models(tempfit_state.pp_spec, force=True)
        tempfit.init_extinction_curves(tempfit_state.pp_spec, force=True)

        # Append the model to the coadd spectrum.
        coadd_spectra, _ = tempfit.append_corrections_and_templates(
            tempfit_state,
            coadd_spectra, None,
            context.state.tempfit_results.rv_fit,
            context.state.tempfit_results.params_fit,
            a_fit=None,
            match='template',
            append_correction=True,
            apply_correction=True,
        )

        # Update spectrum metadata
        for arm in coadd_spectra:
            for s in coadd_spectra[arm]:
                if s is not None:
                    s.ext = context.state.tempfit_results.params_fit.get('ebv', None)
                    s.redshift, s.redshift_err = Physics.vel_to_z(
                        context.state.tempfit_results.rv_fit,
                        context.state.tempfit_results.rv_err
                    )

        context.pipeline.append_spectra_params(coadd_spectra, context.state.tempfit_results)

        # Set the new mask bits of the temp-fitted spectra. The two bits are:
        # - pixels excluded from template fitting
        # - pixels where the flux model cannot be trusted
        for arm, ei, mi, spec in context.state.tempfit.enumerate_spectra(
            coadd_spectra,
            per_arm=False, per_exp=False,
            include_none=False,
            include_masked=False,
            mask_bits=context.state.tempfit.mask_bits
        ):

            # Set the mask bit for pixels excluded from template fitting
            spec.append_mask(
                tempfit_state.pp_spec[arm][ei].mask,
                mask_bits=context.state.tempfit_mask_bits_exclude)

            # Set the mask bit for pixels outside the range where the flux model can be trusted
            spec.append_mask(
                context.state.tempfit.get_model_mask(tempfit_state, arm, ei),
                mask_bits=context.state.tempfit_mask_bits_bad_flux_model)

        context.state.coadd_tempfit_state = tempfit_state
        context.state.coadd_tempfit_results = ModelGridTempFitResults.from_state(tempfit_state)

        return coadd_spectra

    def __init_stacker_trace(self, context, arm=None):
        """
        Initialize the trace object if tracing is enabled for the pipeline
        """

        if context.trace is not None:
            trace = SpectrumStackerTrace(id=context.id)
            trace.init_from_args(None, None, context.config.coadd.trace_args)
            if arm is not None:
                id = f'{context.id}-{arm}'
            else:
                id = context.id
            trace.update(figdir=context.trace.figdir, logdir=context.trace.logdir, id=id)

            # Set the figure output file format and destination
            trace.copy_figure_output(context.trace)
        else:
            trace = None

        return trace
    
    def __init_stacker(
        self,
        context,
        arm,
        no_data_bit,
        exclude_bits,
    ):
        """
        Initialize a spectrum stacker object for the given arm.

        Arguments:
        ----------
        context : pipeline context
            Pipeline context containing configuration and state.
        arm : str
            Arm identifier used to select the SNR calculator and mask flags.
        no_data_bit : int, optional
            Set this bit for pixels with no coverage.
        exclude_bits : int, optional
            Exclude pixels with any of these mask bits set.
        """

        # Initialize the stacker object
        trace = self.__init_stacker_trace(context, arm)
        stacker = SpectrumStacker(trace)
        stacker.spectrum_type = PfsStellarSpectrum
        stacker.snr = context.state.snr[arm]
        stacker.snr_mask_flags = context.config.arms[arm]['snr']['mask_flags']
        stacker.mask_no_data_bit = no_data_bit
        stacker.mask_exclude_bits = exclude_bits

        # The wavelength grid and the resampling method are defined for each arm separately
        stacker.resampler = RESAMPLERS[context.config.coadd.resampling[arm].resampler]()
        stacker.init_from_args(None, None, {
            **context.config.coadd.stacker_args,
            **context.config.coadd.resampling[arm].to_dict(),
        })

        return stacker

    def __merge_spectra(self, context, coadd_spectra, no_data_bit, exclude_bits):
        # Merge the single arm spectra into a single spectrum
        # TODO: Now we assume that there is no overlap between the arms
        #       If we want to process observations with overlapping arms, we need to modify this
        merger = self.__init_merger(context, no_data_bit, exclude_bits)
        merged_spectrum = merger.merge(coadd_spectra)

        # TODO: sky? covar? covar2? - these are required for a valid PfsFiberArray
        # TODO: these should go into the stacker class
        merged_spectrum.covar = np.zeros((3,) + merged_spectrum.wave.shape)
        merged_spectrum.covar[1, :] = merged_spectrum.flux_err**2
        merged_spectrum.covar2 = np.zeros((1, 1), dtype=np.float32)

        # Update spectrum metadata
        merged_spectrum.ext = context.state.tempfit_results.params_fit.get('ebv', None)
        merged_spectrum.redshift, merged_spectrum.redshift_err = Physics.vel_to_z(
            context.state.tempfit_results.rv_fit,
            context.state.tempfit_results.rv_err
        )

        context.pipeline.append_spectrum_params(merged_spectrum, context.state.tempfit_results)

        # # Figure out the mask bits
        # mask_bits_tempfit_exclude = 0
        # mask_bits_bad_flux_model = 0
        # for arm in coadd_spectra:
        #     for s in coadd_spectra[arm]:
        #         if s is not None:
        #             mask_bits_tempfit_exclude = s.get_mask_bits([ context.config.tempfit.mask_flag_tempfit_exclude])
        #             mask_bits_bad_flux_model = s.get_mask_bits([ context.config.tempfit.mask_flag_bad_flux_model])
        #             break

        # context.state.tempfit.append_mask(
        #     merged_spectrum,
        #     context.state.tempfit_state.pp_spec[arm][ei].mask,
        #     mask_bits=mask_bits_tempfit_exclude)

        # # Set the mask bit based on the template as well
        # context.state.tempfit.append_mask(
        #     merged_spectrum,
        #     context.state.tempfit_state.pp_temp[arm][ei].mask,
        #     mask_bits=mask_bits_bad_flux_model)

        context.state.coadd_merger = merger

        return merged_spectrum

    def __init_merger_trace(self, context, arm=None):
        """
        Initialize the trace object if tracing is enabled for the pipeline
        """

        if context.trace is not None:
            trace = SpectrumMergerTrace(id=context.id)
            trace.init_from_args(None, None, context.config.coadd.trace_args)
            if arm is not None:
                id = f'{context.id}-{arm}'
            else:
                id = context.id
            trace.update(figdir=context.trace.figdir, logdir=context.trace.logdir, id=id)

            # Set the figure output file format and destination
            trace.copy_figure_output(context.trace)
        else:
            trace = None

        return trace

    def __init_merger(
            self, context,
            no_data_bit,
            exclude_bits):

        # Initialize the stacker object
        trace = self.__init_merger_trace(context)
        stacker = SpectrumMerger(trace)
        stacker.spectrum_type = PfsStellarSpectrum
        stacker.mask_no_data_bit = no_data_bit
        stacker.mask_exclude_bits = exclude_bits
        stacker.init_from_args(None, None, context.config.coadd.stacker_args)

        return stacker
    
    #endregion
    #region Finish

    def finish(self, context):

        input_spectra = context.state.coadd_input_spectra
        coadd_spectra = context.state.coadd_results.coadd_spectra
        merged_spectrum = context.state.coadd_results.merged_spectrum

        # Copy target, observations and mask flags from the input spectra
        target, observations, mask_flags = context.pipeline.collect_spectra_metadata(input_spectra)
        context.pipeline.append_spectra_metadata(coadd_spectra, target=target, observations=observations, mask_flags=mask_flags)
        
        merged_observations = merge_observations(list(observations.values()))
        context.pipeline.append_spectrum_metadata(merged_spectrum, target=target, observations=merged_observations, mask_flags=mask_flags)

        # Add the extra mask flags to the spectra and then determine the mask values
        context.pipeline.add_spectra_extra_mask_flags(coadd_spectra, context.config.coadd.mask_flags_extra)
        context.pipeline.add_spectrum_extra_mask_flags(merged_spectrum, context.config.coadd.mask_flags_extra)

        if context.trace is not None:
            context.trace.on_coadd_finish_stack(coadd_spectra)
            context.trace.on_coadd_finish_merge(merged_spectrum)

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    #endregion
    #region Cleanup
    
    def cleanup(self, context):
        # TODO: free up memory after coadd
        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    #endregion