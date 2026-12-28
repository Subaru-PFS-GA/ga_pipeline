import os
import numpy as np

from ...setup_logger import logger

import pfs.datamodel
from pfs.datamodel import *
from pfs.ga.pfsspec.core.obsmod.psf import GaussPsf, PcaPsf
from pfs.ga.pfsspec.core.obsmod.stacking import SpectrumStacker, SpectrumStackerTrace
from pfs.ga.pfsspec.core.obsmod.stacking import SpectrumMerger, SpectrumMergerTrace
from pfs.ga.pfsspec.survey.pfs import PfsStellarSpectrum
from pfs.ga.pfsspec.survey.pfs.utils import *

try:
    from chemfit import ChemFit, LocalFit, LocalGrid
except ImportError as e:
    logger.warning(f'Failed to import chemfit: {e}')
    ChemFit = None
    LocalFit = None
    LocalGrid = None

from pfs.ga.pfsspec.stellar import StellarSpectrum
from pfs.ga.pfsspec.core import Physics
from .coaddstepmixin import CoaddStepMixin
from ...chemfit import ChemFitResults, LocalFitWrapper
from ...common import Pipeline, PipelineError, PipelineStep, PipelineStepResults
from ..config import GAPipelineConfig

class ChemFitStep(PipelineStep, CoaddStepMixin):

    # Map TempFit parameters to ChemFit parameters
    # Not all of these are actually used by ChemFit
    TEMPFIT_PARAM_MAP = {
        'M_H': 'zscale',
        'T_eff': 'teff',
        'log_g': 'logg',
        'a_M': 'alpha',
        'C': 'carbon',
        'ebv': 'ebv',
        'v_los': 'z'
    }
    
    # Map ChemFit parameters to TempFit parameters
    CHEMFIT_PARAM_MAP = {v: k for k, v in TEMPFIT_PARAM_MAP.items()}

    # List of params that ChemFit.gridfit accepts
    ALLOWED_GRIDFIT_PARAMS = ['teff', 'logg', 'carbon']

    def __init__(self, name=None):
        super().__init__(name)

    def init(self, context):
        if not context.config.run_chemfit:
            logger.info('Chemical abundance fitting is disabled, skipping...')
            return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=True)

        # Depending on the configuration, we may want to use the coadded spectrum
        # or the individual exposures
        if context.config.chemfit.fit_coadd:
            if not context.config.run_coadd:
                logger.info('Spectrum stacking is disabled, skipping step.')
                return PipelineStepResults(success=True, skip_remaining=True, skip_substeps=True)

            # Use the coadded spectrum to find the available arms for chemical fitting
            avail_arms = set(context.state.coadd_results.coadd_spectra.keys())
        else:
            # Use the individual exposures to find the available arms for chemical fitting
            avail_arms = set(context.state.tempfit_spectra.keys())
        
        logger.info(f'Available arms for ChemFit: {sorted(avail_arms)}')

        # Verify that all arms required in the config are available. Keep the order of the arms
        # as in the config.
        context.state.chemfit_arms = []
        for arm in context.config.chemfit.fit_arms:
            message = f'ChemFit requires arm `{arm}` which is not observed.'
            if context.config.chemfit.require_all_arms and arm not in avail_arms:
                raise PipelineError(message)
            elif arm not in avail_arms:
                logger.warning(message)
            else:
                context.state.chemfit_arms.append(arm)

        # Re-load the point spread function model, it will have to match the localgrid templates
        context.state.chemfit_psf = self.__chemfit_load_psf(context, context.state.chemfit_arms)
                
        logger.info(f'Using arms for ChemFit: {context.state.chemfit_arms}')

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    def __chemfit_load_psf(self, context, arms):
        # Right now load a PSF file generate by the ETC        
        # TODO: Modify this to use PSF from 2D pipeline instead of ETC
        
        gauss_psf = {}
        for arm in arms:
            if isinstance(context.config.tempfit.psf_path, dict):
                fn = context.config.tempfit.psf_path[arm].format(arm=arm)
            else:
                fn = context.config.tempfit.psf_path.format(arm=arm)
            gauss_psf[arm] = GaussPsf()
            gauss_psf[arm].load(fn)

        return gauss_psf

    def __update_wave_mask(self, context, rv):
        # Update the masks to match the best guess RV

        # Use the chemfit mask.
        if 'masks' in context.config.chemfit.settings and \
            context.config.chemfit.settings['masks'] is not None:

            wave_exclude = {
                'rest': context.config.chemfit.settings['masks'].get('rest', []),
                'obs': context.config.chemfit.settings['masks'].get('lab', [])
            }
        else:
            wave_exclude = None

        # context.state.tempfit.wave_include = context.pipeline.normalize_wave_intervals(
        #     context.config.tempfit.wave_include,
        #     frame = 'both',
        #     rv = rv
        # )

        context.state.tempfit.wave_exclude = context.pipeline.normalize_wave_intervals(
            wave_exclude,
            frame = 'both',
            rv = rv
        )

        pass

    def __calculate_jacobian(self, context):

        """
        Calculate the Jacobian of the flux with respect to the atmospheric parameters using TempFit.
        """

        # First we reset the tempfit object because the mask is different from what's used
        # before. Then we reinitialize the flux correction model and the extinction curves
        # and re-evaluate the best-fit model. The Jacobian is then calculate as the numeric
        # derivative of the flux with respect to the atmospheric parameters.

        # Tempfit returns the Jacobian for each arm and each exposure separately, but since
        # we work with the coadded spectra, we will have one "exposure" per arm.
        # Then we combine the Jacobians from all arms to form a single matrix. This is the
        # step when the chemfit mask is applied to make sure that the shape of the Jacobian
        # from tempfit matches the shape of the Jacobian chemfit computes with respect to
        # the abundances.

        # TODO: this is very similar to what's happening in CoaddStep.__fit_coadd_spectra

        tempfit = context.state.tempfit
        self.__update_wave_mask(context, context.state.tempfit_results.rv_fit)
        tempfit.reset()

        tempfit_state = tempfit.init_state(
            context.state.coadd_results.coadd_spectra,
            rv_fixed = context.state.tempfit_state.rv_fixed,
            params_fixed = context.state.tempfit_state.params_fixed,
            fluxes = context.state.tempfit_fluxes)

        # Copy best fit parameters from likelihood stacking results
        tempfit_state.copy_from_results(context.state.tempfit_results)

        # Initialize the correction models and extinction curves to match
        # the wavelength grid of the coadded spectra
        tempfit.init_correction_models(tempfit_state.pp_spec, force=True)
        tempfit.init_extinction_curves(tempfit_state.pp_spec, force=True)

        # Calculate the Jacobian needed for the final covariance matrix in ChemFit
        tempfit_results, tempfit_state = tempfit.calculate_jac_ml(
            tempfit_state,
            normalize_continuum = context.config.chemfit.normalize_continuum,
        )

        # Chemfit's localfit expects the Jacobian in teff, logg and carbon only
        # Combine the arms to a single matrix and keep only the relevant rows of
        # the Jacobian. Also apply the mask that will be used with chemfit so the
        # number of wavelength bins will match.

        # TODO: make sure arms are enumerated in the right order

        jac = []
        for arm in context.state.chemfit_arms:
            # TODO: we need the very same mask that chemfit uses
            spec = context.state.coadd_results.coadd_spectra[arm][0]
            mask = context.state.tempfit.get_full_mask(spec)
            jac.append(tempfit_results.jac[arm][0][mask, :])

        jac = np.concatenate(jac)

        jac_params = []
        if jac is not None:
            keep = []
            for i, p in enumerate(tempfit_results.jac_params):
                # Include only params that chemfit can handle and
                # for which the jacobian is correct
                cp = self.TEMPFIT_PARAM_MAP.get(p, None)
                if cp in self.ALLOWED_GRIDFIT_PARAMS and np.all(np.isfinite(jac[:, i])):
                    jac_params.append(cp)
                    keep.append(i)

            jac = jac[:, keep]
        else:
            jac_params = []
            jac = None

        return jac, jac_params

    def __convert_spectra(self, context):
        chemfit_spectra = {}
        wl = {}
        flux = {}
        ivar = {}
        for arm in context.state.chemfit_arms:
            # Coadds have a single spectrum only for each arm

            # Create a new spectrum object that's going to be returned by the pipeline step
            # Make sure nothing is inherited from tempfit
            s = context.state.coadd_results.coadd_spectra[arm][0].copy()
            z = Physics.vel_to_z(context.state.tempfit_results.rv_fit)
            
            # Create a mask to pass in good pixels only. ChemFit cannot take a
            # simple bitmask, so we will simply set the flux to NaN for the masked
            # pixels but pass in all wavelength values, otherwise it would be difficult
            # to retreive the final model from ChemFit.localfit.
            
            # NOTE: we must use the same mask as for tempfit, otherwise
            #       the jacobians will have different shapes and localfit will fail
            mask = context.state.tempfit.get_full_mask(s)

            # Correct for extinction
            ebv = context.state.coadd_tempfit_results.params_fit.get('ebv', None)
            if ebv is not None:
                s.correct_extinction(ebv=ebv)

            # Convert to air wavelengths, if requested
            # NOTE: original chemfit works in air wavelength because the localgrid
            #       generates spectra in air wavelengths.
            if context.config.chemfit.use_air_wavelength:
                s.vac_to_air()

            # Convert to rest-frame wavelengths, use full wavelength array
            s.set_restframe()
            wl[arm] = s.wave

            # Normalize the observed spectrum with the tempfit continuum, when available
            if context.config.chemfit.normalize_continuum and s.line is not None:
                flux[arm] = np.where(mask, s.line, np.nan)
                ivar[arm] = 1.0 / np.where(mask, s.line_err, np.nan) ** 2 if s.line_err is not None else None
            elif context.config.chemfit.normalize_continuum and s.cont is not None:
                flux[arm] = np.where(mask, s.flux / s.cont, np.nan)
                ivar[arm] = 1.0 / np.where(mask, s.flux_err / s.cont, np.nan) ** 2 if s.flux_err is not None else None
            elif context.config.chemfit.normalize_continuum:
                raise ValueError("Cannot normalize continuum: no line or continuum available in the spectrum.")
            else:
                flux[arm] = np.where(mask, s.flux, np.nan)
                ivar[arm] = 1.0 / np.where(mask, s.flux_err, np.nan) ** 2 if s.flux_err is not None else None

            s.flux_model = None
            s.line_model = None

            chemfit_spectra[arm] = [ s ]

        # Add the extra mask flags to the spectra and then determine the mask values
        context.pipeline.add_spectra_extra_mask_flags(chemfit_spectra, context.config.chemfit.mask_flags_extra)

        return chemfit_spectra, wl, flux, ivar

    def __convert_tempfit_params(self, context):
        gridfit_params = {}

        for key in context.state.tempfit_results.params_fit:
            if key in self.TEMPFIT_PARAM_MAP:
                value = context.state.tempfit_results.params_fit[key]
                error = context.state.tempfit_results.params_err[key]
                gridfit_params[self.TEMPFIT_PARAM_MAP[key]] = (value, error)

        return gridfit_params

    def __mimic_gridfit_results(
        self,
        context,
        jac, jac_params,
        wl, flux, ivar,
        gridfit_params
    ):

        """
        Create a dictionary that mimics the structure of gridfit results for ChemFit.
        """
        
        gridfit_results = {
            'fit': gridfit_params,
            'errors': {},
            'localfit': {
                'wl': wl,
                'flux': flux,
                'ivar': ivar,

                # NOTE: this would be the mask ranges, converted into the rest-frame but
                #       we don't apply a mask in chemfit, we simply don't pass the masked
                #       pixels to it.
                'mask': [],

                'jacobian': [ jac_params, jac ],
                'gridfit': gridfit_params
            }
        }

        return gridfit_results

    def _init_merger(self, context,
                       no_data_bit=1,
                       exclude_bits=0):

        # Initialize the stacker object
        stacker = SpectrumStacker()
        stacker.spectrum_type = PfsStellarSpectrum
        stacker.mask_no_data_bit = no_data_bit
        stacker.mask_exclude_bits = exclude_bits

        return stacker

    def __extract_results(
        self,
        context,
        localfit,
        chemfit_spectra,
        gridfit_results,
        localfit_results
    ):

        """
        Extract the results from the ChemFit localfit output and update the
        state of the pipeline.
        """

        # Bit mask for the NO_DATA flag
        context.state.chemfit_mask_bits_no_data = context.pipeline.get_mask_bits(
            chemfit_spectra,
            [ context.config.chemfit.mask_flag_no_data ]
        )

        # This mask indicates pixels that are excluded from chemfit for any reason
        context.state.chemfit_mask_bits_exclude = context.pipeline.get_mask_bits(
            chemfit_spectra,
            context.config.chemfit.mask_flags_exclude
        )

        # Bit mask for the CHEMFIT_EXCLUDE flag
        # This mask indicates pixels that are excluded when fitting abundances
        context.state.chemfit_mask_bits_chemfit_exclude = context.pipeline.get_mask_bits(
            chemfit_spectra,
            [ context.config.chemfit.mask_flag_chemfit_exclude ]
        )

        # Bit mask for the BAD_LINEMODEL flag
        # This mask is set outside the valid region of the continuum correction
        context.state.chemfit_mask_bits_bad_line_model = context.pipeline.get_mask_bits(
            chemfit_spectra,
            [ context.config.chemfit.mask_flag_bad_line_model ]
        )
        
        # Append the best localfit model to the spectra
        sorted_arms = sorted(list(context.state.chemfit_arms))
        for arm in gridfit_results['localfit']['wl']:
            s = chemfit_spectra[arm][0]
            arm_mask = localfit_results['extra']['arm_index'] == sorted_arms.index(arm)
            
            # Model flux which is continuum-normalized when normalize_continuum is enabled.
            flux = localfit_results['extra']['model']['flux'][arm_mask]

            # When cont_model is not None, this is the fitted correction,
            # otherwise, it is the fitted continuum.
            cont_mask = localfit_results['extra']['cont_mask'][arm_mask]
            cont = localfit_results['extra']['model']['cont'][arm_mask]

            # Mask for pixels used for the abundance fitting
            chemfit_mask = localfit_results['extra']['mask'][arm_mask]
            
            s.append_mask(chemfit_mask, context.state.chemfit_mask_bits_chemfit_exclude)
            s.append_mask(~np.isnan(flux), context.state.chemfit_mask_bits_bad_line_model)
        
            if context.config.chemfit.normalize_continuum:
                # TODO: multiply by the continuum fitted by localfit
                s.cont_corr = cont
                s.line_model = flux
            else:

                # TODO: verify this branch
                raise NotImplementedError("Non-normalized continuum branch not implemented")

                s.flux_model = flux * cont
                s.cont = cont

                # Since we passed an extinction-corrected spectrum to ChemFit, now apply it to
                # the model to match the non-corrected flux
                ebv = context.state.tempfit_results.params_fit.get('ebv', None)
                if ebv is not None:
                    s.apply_extinction(ebv=ebv)

        merged_spectrum = self.__merge_spectra(
            context,
            chemfit_spectra,
            context.state.chemfit_mask_bits_no_data,
            context.state.chemfit_mask_bits_exclude
        )

        # _, _, _, mask_flags = self._get_mask_flags(context, chemfit_spectra)
        # self._append_metadata(context, chemfit_spectra, merged_spectrum, mask_flags)

        merged_spectrum.mask_flags = {}

        # TODO: review this because pp_spec and pp_temp are the single-exposure ones

        # for arm, ei, mi, spec in context.state.tempfit.enumerate_spectra(
        #     coadd_spectra,
        #     per_arm=False, per_exp=False,
        #     include_none=False,
        #     include_masked=False,
        #     mask_bits=context.state.tempfit.mask_bits
        # ):

        #     # Set the mask bit for pixels excluded from template fitting
        #     context.state.tempfit.append_mask(
        #         spec,
        #         context.state.tempfit_state.pp_spec[arm][ei].mask,
        #         mask_bits=mask_bits_tempfit_exclude)

        #     # Set the mask bit based on the template as well
        #     context.state.tempfit.append_mask(
        #         spec,
        #         context.state.tempfit_state.pp_temp[arm][ei].mask,
        #         mask_bits=mask_bits_bad_flux_model)

        abund_free = [ p for p in localfit.settings['elements'] ]
        abund_fit = {}
        abund_err = {}
        abund_flags = {}

        # Figure out the free parameters
        params_free = [ self.CHEMFIT_PARAM_MAP[p] for p in localfit.settings['gridfit_offsets'] ]
        params_fit = {}
        params_err = {}
        params_flags = {}
        cov_params = []

        def is_valid_error(params_err, p):
            return (params_err is not None and
                self.CHEMFIT_PARAM_MAP[p] in params_err and
                params_err[self.CHEMFIT_PARAM_MAP[p]] is not None and
                not np.isnan(params_err[self.CHEMFIT_PARAM_MAP[p]]))

        def get_error(params_err, p):
            return params_err[self.CHEMFIT_PARAM_MAP[p]]

        def is_param_edge(params_bounds, p, value, tol=1e-5):
            return (self.CHEMFIT_PARAM_MAP[p] in params_bounds and
                np.any(np.abs(np.array(params_bounds[self.CHEMFIT_PARAM_MAP[p]]) - localfit_results['fit'][p]) < tol))

        def is_abund_edge(params_bounds, p, value, tol=1e-5):
            return np.any(np.abs(np.array(params_bounds[p]) - value) < tol)
        
        # Add free parameters
        for p in localfit_results['extra']['dof']:
            if p in self.CHEMFIT_PARAM_MAP:
                # It's an atmospheric parameter
                if p in localfit_results['fit']:
                    value = localfit_results['fit'][p]
                    error = None
                    flag = ChemFitFlag.OK

                    if (p in localfit_results['errors'] and
                        localfit_results['errors'][p] is not None and
                        not np.isnan(localfit_results['errors'][p])):

                        error = localfit_results['errors'][p]
                    elif is_valid_error(context.state.coadd_tempfit_results.params_err, p):
                        error = get_error(context.state.coadd_tempfit_results.params_err, p)
                    elif is_valid_error(context.state.tempfit_results.params_err, p):
                        error = get_error(context.state.tempfit_results.params_err, p)
                    else:
                        error = np.nan
                        flag |= ChemFitFlag.BADERROR

                # Flag params on the edge, etc
                # Note that these params are inherited from GridFit
                if is_param_edge(context.state.tempfit_state.params_bounds, p, value):
                    flag |= ChemFitFlag.PARAMEDGE

                params_fit[self.CHEMFIT_PARAM_MAP[p]] = value
                params_err[self.CHEMFIT_PARAM_MAP[p]] = error
                params_flags[self.CHEMFIT_PARAM_MAP[p]] = flag

                cov_params.append(self.CHEMFIT_PARAM_MAP[p])
            else:
                # It's an abundance, get name of element from [Xx/H] notation
                p = p[1:p.index('/')]

                value = localfit_results['fit'][f'[{p}/H]']
                error = localfit_results['errors'][f'[{p}/H]']
                flag = ChemFitFlag.OK

                if is_abund_edge(localfit.settings['virtual_dof'], p, value):
                    flag |= ChemFitFlag.PARAMEDGE

                abund_fit[p] = value
                abund_err[p] = error
                abund_flags[p] = flag

                cov_params.append(p)

        # Include parameters that come from GridFit (or TempFit)
        gridfit_params = gridfit_results['localfit']['gridfit'] 
        for p in gridfit_params:
            if p in self.CHEMFIT_PARAM_MAP and self.CHEMFIT_PARAM_MAP[p] not in params_fit:
                flag = ChemFitFlag.OK
                value = np.atleast_1d(gridfit_params[p])

                # TODO: test if param is re-fitted by localfit like logg
                
                # Set the value, must always exist
                params_fit[self.CHEMFIT_PARAM_MAP[p]] = value[0]

                if value.size > 1:
                    params_err[self.CHEMFIT_PARAM_MAP[p]] = value[1]
                else:
                    params_err[self.CHEMFIT_PARAM_MAP[p]] = np.nan
                    flag |= ChemFitFlag.BADERROR
                
                params_flags[self.CHEMFIT_PARAM_MAP[p]] = flag

        # Global flags
        # TODO: test and review when chemfit fails
        flags = ChemFitFlag.OK
        
        chemfit_results = ChemFitResults(
            chemfit_spectra = chemfit_spectra,
            merged_spectrum = merged_spectrum,

            rv_fit = None,
            rv_err = None,
            rv_mcmc = None,
            rv_flags = None,

            abund_free = abund_free,
            abund_fit = abund_fit,
            abund_err = abund_err,
            abund_mcmc = None,
            abund_flags = abund_flags,

            params_free = params_free,
            params_fit = params_fit,
            params_err = params_err,
            params_mcmc = None,
            params_flags = params_flags,

            jac = localfit_results['extra']['jac'],
            jac_params = cov_params,
            
            cov = localfit_results['extra']['cov'],
            cov_params = cov_params,

            flags = flags
        )

        return chemfit_results

    # TODO: these are the same in coaddstep

    def __init_merger_trace(self, context, arm=None):
        """
        Initialize the trace object if tracing is enabled for the pipeline
        """

        if context.trace is not None:
            trace = SpectrumMergerTrace(id=context.id)
            trace.init_from_args(None, None, context.config.chemfit.trace_args)
            if arm is not None:
                id = f'{context.id}-{arm}'
            else:
                id = context.id
            trace.update(figdir=context.trace.figdir, logdir=context.trace.logdir, id=id)

            # Set the figure output file format
            trace.figure_formats = context.trace.figure_formats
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
        stacker.init_from_args(None, None, context.config.chemfit.stacker_args)

        return stacker

    def __merge_spectra(self, context, chemfit_spectra, no_data_bit, exclude_bits):
        # Merge the single arm spectra into a single spectrum
        # TODO: Now we assume that there is no overlap between the arms
        #       If we want to process observations with overlapping arms, we need to modify this
        merger = self.__init_merger(context, no_data_bit, exclude_bits)
        merged_spectrum = merger.merge(chemfit_spectra)

        # TODO: sky? covar? covar2? - these are required for a valid PfsFiberArray
        # TODO: these should go into the stacker class
        merged_spectrum.sky = np.zeros(merged_spectrum.wave.shape)
        merged_spectrum.covar = np.zeros((3,) + merged_spectrum.wave.shape)
        merged_spectrum.covar[1, :] = merged_spectrum.flux_err**2
        merged_spectrum.covar2 = np.zeros((1, 1), dtype=np.float32)

        # Update spectrum metadata
        merged_spectrum.ext = context.state.tempfit_results.params_fit.get('ebv', None)
        merged_spectrum.redshift, merged_spectrum.redshift_err = Physics.vel_to_z(
            context.state.tempfit_results.rv_fit,
            context.state.tempfit_results.rv_err
        )

        # # Figure out the mask bits
        # mask_bits_tempfit_exclude = 0
        # mask_bits_bad_flux_model = 0
        # for arm in chemfit_spectra:
        #     for s in chemfit_spectra[arm]:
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

        context.state.chemfit_merger = merger

        return merged_spectrum

    def run(self, context):
        # Repeat fitting the coadded spectrum using the original model grid but
        # this time apply the chemfit mask and keep RV fixed. This is the
        # substitute of chemfit.gridfit

        # TODO: do we want to use the fluxes in this fit? We keep T_eff fixed anyway

        coadd_spectra = context.state.coadd_results.coadd_spectra

        tempfit = context.state.tempfit
        self.__update_wave_mask(context, context.state.tempfit_results.rv_fit)
        tempfit.reset()

        # Keep RV and T_eff fixed, refine the rest of the parameters
        rv_fixed = True
        params_0 = context.state.tempfit_results.params_fit.copy()
        params_fixed = context.state.tempfit_state.params_fixed.copy()
        for p in ['T_eff', 'ebv']:
            if p not in params_fixed:
                value = context.state.tempfit_results.params_fit[p]
                params_0[p] = value
                params_fixed[p] = value

        tempfit_state = tempfit.init_state(
            coadd_spectra,
            rv_0 = context.state.tempfit_results.rv_fit,
            rv_fixed = rv_fixed,
            params_0 = params_0,
            params_fixed = params_fixed,
            fluxes = None)

        tempfit_results, tempfit_state = tempfit.run_ml(
            tempfit_state,
            method='gradient')

        # Some of the parameters have changed so calculate the flux scale again
        tempfit_state.flux_scale, tempfit_state.flux_scale_err = tempfit.calculate_flux_scale(
            context.state.tempfit_fluxes,
            params=tempfit_results.params_fit,
            ebv=tempfit_results.params_fit.get('ebv', None))

        # TODO: can we use these refined results but switch back to the tempfit
        #       mask to evaluate the flux correction and calculate the best-fit model
        #       according to that?

        # TODO: add trace hook
        #       note that the flux correction model is incorrect here
        #       because we use the chemfit mask
        # Append the flux correction model to the coadded spectra
        coadd_spectra, _ = tempfit.append_corrections_and_templates(
            tempfit_state,
            coadd_spectra, None,
            tempfit_results.rv_fit,
            tempfit_results.params_fit,
            a_fit=None,
            match='template',
            apply_correction=True,
        )
        
        # ChemFit.localfit expects the Jacobian of the flux with respect to the
        # atmospheric parameters. Tempfit does not, by default, provide it becase
        # we calculate the full Hessian instead to estimate the covariances.
        jac, jac_params = self.__calculate_jacobian(context)

        # Convert pfsspec spectra to chemfit format
        chemfit_spectra, wl, flux, ivar = self.__convert_spectra(context)

        if context.trace is not None:
            context.trace.on_chemfit_start(chemfit_spectra)

        # Convert the best-fit TempFit parameters to ChemFit parameters
        gridfit_params = self.__convert_tempfit_params(context)

        # Create a dictionary that mimics the structure of gridfit results.
        # This will be used to pass directly to ChemFit.localfit and prevent
        # re-calculating the gridfit results from scratch.
        gridfit_results = self.__mimic_gridfit_results(
            context,
            jac, jac_params,
            wl, flux, ivar,
            gridfit_params
        )
        
        # Initialize a localfit object using the settings from the gapipe config        
        # localfit = LocalFit()
        localfit = LocalFitWrapper(
            tempfit, tempfit_state,
            chemfit_spectra,
            model_resolution=context.config.chemfit.model_resolution,
            gauss_psf=context.state.chemfit_psf)
        localfit.settings = context.config.chemfit.settings

        # Remove unused arms from settings
        localfit.settings['arms'] = {
            arm: v
            for arm, v in localfit.settings['arms'].items()
            if arm in context.config.chemfit.fit_arms
        }

        localfit.settings['air_wl'] = context.config.chemfit.use_air_wavelength

        # Override the mask because it is already applied to the spectra
        localfit.settings['masks'] = []
        if context.config.chemfit.normalize_continuum:
            localfit.settings['cont_model'] = 'spline'
            # localfit.settings['cont_pix']
            # localfit.settings['spline_order']

        # Override chemfit scratch location to use work directory
        if localfit.settings['scratch'] is None:
            # Set the scratch directory to the work directory.
            dir = context.pipeline.get_product_workdir()
            localfit.settings['scratch'] = os.path.join(dir, 'chemfit_scratch')

        if context.config.chemfit.use_kurucz_torch:

            if False:
                from kurucz.io.hdf5 import Hdf5Reader
                from kurucz.compat.basicatlas import BasicAtlasRestartGrid
                from kurucz.service import ModelSetup, LocalGenerator
                from kurucz.spectrum import SpectrumOptions, InstrumentParams, InstrumentOptions
                from kurucz.response import ResponseOptions
                from ...chemfit import KuruczTorchGrid

                # Load the list lists
                with Hdf5Reader("/datascope/subaru/data/chemfit/lines/all/linelist.h5") as reader:
                    line_list = reader.read_line_list(
                        "",
                        windows=None,
                        margin=None)

                # Load the BasicATLAS restart grid
                atmosphere_grid = BasicAtlasRestartGrid("/datascope/subaru/data/chemfit/restarts/BasicATLAS/light.h5")

                model_setup = ModelSetup(
                    name = 'gapipe-chemfit',
                    # line_list = dict(
                    #     plain = LINE_LIST_FILE,
                    #     special = SPECIAL_LINES_FILE,
                    #     settings = LINE_LIST_META_FILE,
                    # ),
                    # atmosphere_grid = ATMOSPHERE_GRID_FILE,
                    # atmosphere_prefix = ATMOSPHERE_PREFIX,
                    spectrum_options = SpectrumOptions.modern(
                        wavelength_ranges = ((350.0, 900.0)),
                        synthesis_resolution = 300000,
                    ),
                    response_options = ResponseOptions(
                        elements = (),
                    ),
                    instrument_params = InstrumentParams(
                        resolving_power = 15000,
                        oversampling = 2,
                    ),
                    instrument_options = InstrumentOptions(
                        air_wavelengths = False,
                    ),
                )

                # Builds KuruczEngine, calls engine.start(), wraps it in a SpectrumService
                generator = LocalGenerator.from_model_setup(
                    model_setup,
                    line_list,
                    atmosphere_grid,
                    continuum_edges = None,           # None: the packaged list
                    lease = 600,                      # seconds a base model is kept
                    max_models = 8,                   # base models kept at once
                    device = "cuda",
                    compile_kernels = True,
                    warm_up_params = dict(T_eff=4500, log_g=1.5, M_H=-1.0, a_M=0.3, C=0.0),
                )
            else:
                from kurucz.service import RemoteGenerator
                from ...chemfit import KuruczTorchGrid

                # Client of the kurucz-torch spectrum service on volta04, see
                # configs/kurucz-torch/volta04. The broker's frontend and the token
                # must match common.yaml there.
                # TODO: move these settings to the gapipe configuration
                generator = RemoteGenerator(
                    "tcp://127.0.0.1:5571",           # frontend of the broker
                    timeout = 900.0,                  # seconds to wait for a reply, including the queue
                    retries = 0,                      # do not resend: a resent request is computed again
                    client = "gapipe",
                    header_format = "json",
                    token = "gapipe-volta04",
                )

            grid = KuruczTorchGrid(localfit, generator=generator)
            localfit.grid = grid
            grid.gridfit = localfit
        else:
            # Create the LocalGrid object that runs ATLAS on the fly
            # TODO: pass in the model grid wrapper to reuse the pfsspec interpolator
            #       instead of ChemFit's
            grid = LocalGrid(localfit)
            localfit.grid = grid
            grid.gridfit = localfit

        # # TODO: remove this after debugging
        # # Override element list to speed up the test.
        # # Keep all settings derived from the element list in sync.
        # elements = ['Mg', 'Ca']
        # localfit.settings['virtual_dof'] = {
        #     elem: localfit.settings['virtual_dof'][elem]
        #     for elem in elements
        # }
        # localfit.settings['elements'] = {
        #     elem: localfit.settings['elements'][elem]
        #     for elem in elements
        # }
        # localfit.settings['default_initial'] = {
        #     elem: localfit.settings['default_initial'][elem]
        #     for elem in elements
        # }

        localfit.settings['fit_normalized'] = context.config.chemfit.normalize_continuum

        # Override the list of atmospheric parameters that are allowed to vary
        # during ChemFit.
        # TODO: maybe allow log g?
        # TODO: specifying the offset will raise an exception at localfit.py:271
        #       "The best-fit value of parameter logg has been updated during the fit.
        #       The provided uncertainty in this parameter therefore cannot be used"
        #       Looks like we just have to make sure the error of the tempfit parameter
        #       is not passed in -- error should be replaced with warning?
        # localfit.settings['gridfit_offsets'] = { 'logg': [-1.0, -0.5, 0.0, 0.5, 1.0] }
        localfit.settings['gridfit_offsets'] = { 'logg': [-0.25, 0.0, 0.25] }
        # localfit.settings['gridfit_offsets'] = { }
        
        # DELETE:
        # localfit.settings['virtual_dof']['logg'] = [-0.5, 0.0, 0.5]
        # localfit.settings['default_initial']['logg'] = gridfit_results['localfit']['gridfit']['logg']
        # del gridfit_results['localfit']['gridfit']['logg']

        # Pass logg without its TempFit error, since it is refitted
        gridfit_params['logg'] = np.atleast_1d(gridfit_params['logg'])[0]

        # TODO: verify scratch location, it seems to take it from local settings
        #       use memory for line lists, etc, if helps with performance

        # TODO: figure out how to monkey-patch convolution,
        #       probably replace simulate_observation entirely

        # TODO: figure out how to save arrays into yaml
        localfit.settings['abun'] = np.array(localfit.settings['abun'])

        # TODO: replace splines with chebyshev in continuum finder

        # TODO: allow higher levels of chemfit

        # Run abundance fitting
        localfit_results = localfit.localfit(**gridfit_results['localfit'], level = 1)

        # Extract results
        context.state.chemfit_results = self.__extract_results(context, localfit, chemfit_spectra, gridfit_results, localfit_results)

        if context.trace is not None:
            context.trace.on_chemfit_finish(chemfit_spectra)

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    def cleanup(self, context):

        # TODO: Clean up any temporary files or directories created during the ChemFit step

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)