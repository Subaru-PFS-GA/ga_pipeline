import os
from collections import defaultdict
import numpy as np
import astropy.units as u
from astropy.time import Time
from astropy.coordinates import SkyCoord, EarthLocation

from pfs.ga.pfsspec.survey.pfs.datamodel import *
from pfs.ga.pfsspec.core import Astro, Physics
from pfs.ga.pfsspec.core.obsmod.resampling import Binning
from pfs.ga.pfsspec.core.obsmod.psf import GaussPsf, PcaPsf
from pfs.ga.pfsspec.core.obsmod.stacking import SpectrumStacker, SpectrumStackerTrace
from pfs.ga.pfsspec.core import Filter
from pfs.ga.pfsspec.stellar.grid import ModelGrid
from pfs.ga.pfsspec.stellar.tempfit import TempFit, ModelGridTempFit, ModelGridTempFitTrace, TempFitFlag, CORRECTION_MODELS, EXTINCTION_MODELS
from pfs.ga.pfsspec.survey.pfs import PfsStellarSpectrum
from pfs.ga.pfsspec.survey.pfs.utils import *

from ...common import PipelineError, PipelineStep, PipelineStepResults

from ...setup_logger import logger

class TempFitStep(PipelineStep):

    PCA_TRUNCATE = 8

    def __init__(self, name=None):
        super().__init__(name)

    #region Run

    def init(self, context):

        if not context.config.run_tempfit:
            logger.info('Template and RV fitting is disabled, skipping step.')
            return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=True)

        # Find the set of available arms in the available files
        avail_arms = set()
        for t in context.state.required_product_types:
            # If it is a container type, use the last element
            if isinstance(t, tuple):
                t = t[-1]

            if issubclass(t, (PfsFiberArray, PfsFiberArraySet, PfsTargetSpectra)):
                avail_arms = avail_arms.union(context.pipeline.get_avail_arms(t))
        logger.info(f'Available arms for TempFit: {sorted(avail_arms)}')

        # Verify that all arms required in the config are available. Keep the order of the arms
        # as in the config because the rounding errors of the fit depend on it.
        context.state.tempfit_arms = []
        for arm in context.config.tempfit.fit_arms:
            message = f'TempFit requires arm `{arm}` which is not observed.'
            if context.config.tempfit.require_all_arms and arm not in avail_arms:
                raise PipelineError(message)
            elif arm not in avail_arms:
                logger.warning(message)
            else:
                context.state.tempfit_arms.append(arm)
        logger.info(f'Using arms for TempFit: {context.state.tempfit_arms}')
        
        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)
    
    #endregion
    #region Load
    
    def load(self, context):
        # Load template grids for the spectroscopic arms
        context.state.tempfit_grids = self.__tempfit_load_model_grids(
            context,
            context.state.tempfit_arms)

        # TODO: this will change once we get real PSFs from the 2DRP
        # TODO: add trace hook to plot the PSFs
        context.state.tempfit_gauss_psf, context.state.tempfit_pca_psf = self.__tempfit_load_psf(
            context,
            context.state.tempfit_arms,
            context.state.tempfit_grids)
        context.state.tempfit_psfs = context.state.tempfit_pca_psf

        # Load template grid for synthetic magnitude computation
        if context.config.tempfit.fit_photometry and context.config.tempfit.synthmag_grid_path is not None:
            context.state.synthmag_grid = self.__tempfit_load_synthmag_grid(context)
        else:
            context.state.synthmag_grid = None

        # Load the filter curves to fit broadband fluxes
        context.state.tempfit_synthmag_filters, context.state.tempfit_synthmag_grids = self.__tempfit_load_filters(context)
        
        # Initialize the TempFit object
        context.state.tempfit, context.state.tempfit_trace = self.__tempfit_init(context)

        # Read the spectra from the data products
        spectra = context.pipeline.read_spectra(
            context.state.required_product_types,
            context.state.tempfit_arms)

        # Update the spectra metadata from the pipeline
        context.pipeline.update_spectra_metadata(
            spectra,
            context.config.target.observations)

        # Calculate the signal to noise for each exposure
        context.pipeline.calculate_snr(
            spectra,
            context.config.arms,
            context.state.snr)
                
        # Keep the observations of all exposures, including those that will be left out, because
        # the identity of the output file depends on them
        context.state.tempfit_observations = merge_observations(
            [ s.observations for arm in spectra for s in spectra[arm].values() if s is not None ])

        # Collect spectra in a format that can be passed to TempFit, i.e
        # handle missing spectra, fully masked spectra, etc.
        context.state.tempfit_spectra = self.__tempfit_collect_spectra(
            context,
            spectra,
            context.state.tempfit_arms,
            skip_mostly_masked=False,
            fiber_status=context.config.tempfit.fiber_status_include,
            mask_flags=context.config.tempfit.mask_flags_exclude)

        if len(context.state.tempfit_spectra) == 0:
            raise PipelineError('There are no good exposures to fit, all of them are missing, masked or left out.')

        # Mask bits to be used when calculating the relative flux scale of the exposures
        context.state.tempfit.norm_mask_bits = context.pipeline.get_mask_bits(
            context.state.tempfit_spectra,
            context.config.tempfit.mask_flags_norm)

        # If fitting the broadband magnitudes, collect the fluxes
        if context.config.tempfit.fit_photometry:
            context.state.tempfit_fluxes = self.__tempfit_collect_fluxes(context)
        else:
            context.state.tempfit_fluxes = None

        context.state.tempfit_photometry_flags = self.__tempfit_get_photometry_flags(context)
        
        if context.trace is not None:
            context.trace.on_load(context.state.tempfit_spectra)

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)
    
    def __tempfit_init(self, context):
        """
        Initialize the RV fit object.
        """

        # NOTE: we do not specify a mask bit here, as the observation mask is
        # already applied when collecting the spectra. The extra masks from the
        # config will be applied later as needed.

        # Initialize the trace that will be used for logging and plotting
        if context.trace is not None:
            trace = ModelGridTempFitTrace(id=context.id)
            trace.init_from_args(None, None, context.config.tempfit.trace_args)

            # Set output directories based on pipeline trace
            trace.figdir = context.trace.figdir
            trace.logdir = context.trace.logdir

            # Set the figure output file format and destination
            trace.copy_figure_output(context.trace)

            # Set the ranges of the corner plot
            trace.param_ranges = context.trace.PARAM_RANGES
        else:
            trace = None

        # Create the correction model which determines if we apply flux correction to
        # the templates or continuum-normalize the observations.
        correction_model = CORRECTION_MODELS[context.config.tempfit.correction_model]()

        if context.config.tempfit.extinction_model is not None:
            extinction_model = EXTINCTION_MODELS[context.config.tempfit.extinction_model]()
        else:
            extinction_model = None

        # Get the mask bit definitions from the configuration
        
        # Create the template fit object that will perform the RV fitting
        tempfit = ModelGridTempFit(
            correction_model=correction_model,
            extinction_model=extinction_model,
            trace=trace)

        tempfit.template_grids = context.state.tempfit_grids
        tempfit.template_psf = context.state.tempfit_psfs

        tempfit.synthmag_filters = context.state.tempfit_synthmag_filters
        tempfit.synthmag_grids = context.state.tempfit_synthmag_grids

        # Initialize the components from the configuration
        tempfit.init_from_args(None, None, context.config.tempfit.tempfit_args)

        # Start with linear interpolation, see `run` for when it is changed
        tempfit.template_interpolation = 'linear'
        tempfit.template_cubic_params = None

        tempfit.correction_model.init_from_args(None, None, context.config.tempfit.correction_model_args)
        if tempfit.extinction_model is not None:
            tempfit.extinction_model.init_from_args(None, None, context.config.tempfit.extinction_model_args)

        return tempfit, trace
    
    def __tempfit_collect_spectra(self,
                                context,
                                input_spectra,
                                use_arms, 
                                skip_mostly_masked=False,
                                fiber_status=None,
                                mask_flags=None):
        """
        Collect spectra that will be used to fit the RV and stacking.

        Exposures with a fiber status that is not in the list of `fiber_status` are left out.
        These are mostly fibers that did not converge to the target, hence only see the sky.

        If all spectra are missing or fully masked in a visit, the visit will be skipped.
        If all spectra are missing or fully masked in an arm, the arm will be skipped.
        """
    
        spectra = { arm: {} for arm in use_arms }
        for arm in use_arms:
            for i, visit, identity, observation in context.config.enumerate_visits():
                spec = input_spectra[arm][visit]

                if spec is not None and fiber_status is not None and \
                    spec.fiber_status is not None and spec.fiber_status.name not in fiber_status:

                    logger.warning(f'Spectrum {spec.get_name()} is left out because the fiber status is {spec.fiber_status.name}.')
                    spec = None

                if spec is not None:

                    # Calculate mask bits to be used for template fitting
                    if mask_flags is not None:
                        spec.mask_bits = spec.get_mask_bits(mask_flags)
                    else:
                        spec.mask_bits = None

                    # Calculate mask. True values mean pixels are not masked and to be
                    # included in the fit.
                    mask = context.state.tempfit.get_full_mask(spec)
                    masked_count = (~mask).sum()

                    if masked_count == mask.size:
                        logger.warning(f'All pixels in spectrum {spec.get_name()} are masked.')
                        spec = None
                    elif skip_mostly_masked and (mask.size - masked_count < context.config.tempfit.min_unmasked_pixels):
                        logger.warning(f'Not enough unmasked pixels in spectrum {spec.get_name()}, '
                                       f'required at least {context.config.tempfit.min_unmasked_pixels}, '
                                       f'found only {mask.size - masked_count}.')
                        spec = None

                spectra[arm][visit] = spec

        # Remove all None visits
        # TODO: after this, the spectra from the same visits won't be aligned
        #       in the lists anymore. Make sure this is taken into account whenever
        #       any logic is used to access spectra by visit id.
        for i, visit, identity, observation in context.config.enumerate_visits():
            non_zero = False
            for arm in use_arms:
                if spectra[arm][visit] is not None:
                    non_zero = True
                    break
            if not non_zero:
                for arm in spectra.keys():
                    del spectra[arm][visit]

        # Remove all None arms
        for arm in use_arms:
            non_zero = False
            for visit in spectra[arm].keys():
                if spectra[arm][visit] is not None:
                    non_zero = True
                    break
            if not non_zero:
                del spectra[arm]

        # Convert dict of visits into lists for each arm
        for arm in use_arms:
            if arm in spectra:
                spectra[arm] = [ spectra[arm][visit] for visit in sorted(spectra[arm].keys()) ]

        return spectra

    def __tempfit_collect_fluxes(self, context):
        """
        Collect photometric fluxes from the spectra. Fluxes are in nJy in the config files but
        converted here to erg/s/cm^2/Hz to match the units of the synthetic fluxes.
        """

        # TODO: do we need to do some kind of mapping here between filter names?

        fluxes = defaultdict(dict)

        # Skip is no photometry is configured
        if context.config.photometry is None:
            return fluxes

        # Group the filters by priority and find the smallest priority value where at
        # least two fluxes are available. Synthetic fluxes can only be calculated for
        # filters that are covered by a model grid.
        filters_by_priority = defaultdict(dict)
        for filter, photometry in context.config.photometry.items():
            if photometry.flux is not None and photometry.flux_error is not None and \
               context.state.tempfit_synthmag_grids[photometry.instrument][filter] is not None:
                
                filters_by_priority[photometry.priority][filter] = photometry

        if len(filters_by_priority) == 0:
            return fluxes

        # Find the highest priority with at least 2 fluxes available. If there is none, fall
        # back to a single flux, which is still good for the absolute flux calibration.
        selected_priority = min(filters_by_priority.keys())
        for priority in sorted(filters_by_priority.keys()):
            if len(filters_by_priority[priority]) >= 2:
                selected_priority = priority
                break

        for filter, photometry in filters_by_priority[selected_priority].items():
            # TODO: handle the case when we only have magnitudes
            fluxes[photometry.instrument][filter] = (
                1e-32 * photometry.flux,
                1e-32 * photometry.flux_error)

        return fluxes
    
    def __tempfit_get_photometry_flags(self, context):
        """
        Determine if the photometric fluxes are sufficient to constrain the fit.
        """

        fluxes = context.state.tempfit_fluxes
        counts = [ len(fluxes[instrument]) for instrument in fluxes ] if fluxes is not None else []

        flags = TempFitFlag.OK
        if sum(counts) == 0:
            flags |= TempFitFlag.NOCOLOR | TempFitFlag.NOPHOTOMETRY
            logger.warning('No photometric fluxes are used, T_eff is not constrained by photometry.')
        elif max(counts) < 2:
            # Colors are only calculated from the bands of the same instrument
            flags |= TempFitFlag.NOCOLOR
            logger.warning('Only a single photometric flux is available, T_eff is not constrained by photometry.')

        return flags

    def __tempfit_load_model_grids(self, context, arms):
        # Load template grids. Make sure each grid is only loaded once, if grid is
        # independent of arm.

        grids = {}
        for arm in arms:
            if isinstance(context.config.tempfit.model_grid_path, dict):
                fn = context.config.tempfit.model_grid_path[arm].format(arm=arm)
            else:
                fn = context.config.tempfit.model_grid_path.format(arm=arm)

            skip = False
            for _, grid in grids.items():
                if grid.filename == fn:
                    grids[arm] = grid
                    skip = True
                    break

            if not skip:
                grid = ModelGrid.from_file(fn, 
                                           preload_arrays=context.config.tempfit.model_grid_preload,
                                           mmap_arrays=context.config.tempfit.model_grid_mmap, 
                                           keep_open=True,
                                           args=context.config.tempfit.model_grid_args,
                                           slice_from_args=False)
                if grid.wave_edges is None:
                    grid.wave_edges = Binning.find_wave_edges(grid.wave)

                grids[arm] = grid

        return grids

    def __tempfit_load_synthmag_grid(self, context):
        # Load the template grid for synthetic photometry calculation

        grid = ModelGrid.from_file(
            context.config.tempfit.synthmag_grid_path, 
            preload_arrays=context.config.tempfit.synthmag_grid_preload,
            mmap_arrays=context.config.tempfit.synthmag_grid_mmap, 
            keep_open=True,
            args=context.config.tempfit.synthmag_grid_args,
            slice_from_args=False)

        if grid.wave_edges is None:
            grid.wave_edges = Binning.find_wave_edges(grid.wave)

        return grid
    
    def __tempfit_load_psf(self, context, arms, grids):
        # Right now load a PSF file generate by the ETC        
        # TODO: Modify this to use PSF from 2D pipeline instead of ETC
        
        gauss_psf = {}
        pca_psf = {}
        for arm in arms:
            if isinstance(context.config.tempfit.psf_path, dict):
                fn = context.config.tempfit.psf_path[arm].format(arm=arm)
            else:
                fn = context.config.tempfit.psf_path.format(arm=arm)
            gauss_psf[arm] = GaussPsf()
            gauss_psf[arm].load(fn)

            if grids is not None:
                wave = grids[arm].wave
            else:
                raise NotImplementedError()

            # Update the kernel size based on the resolution of the model grid
            # Gauss PSF uses sigma internally, grid resolution is l / dl
            if context.config.tempfit.model_grid_resolution is not None:
                if isinstance(context.config.tempfit.model_grid_resolution, dict) and \
                    arm in context.config.tempfit.model_grid_resolution and \
                    context.config.tempfit.model_grid_resolution[arm] is not None:

                    R = context.config.tempfit.model_grid_resolution[arm]
                else:
                    R = context.config.tempfit.model_grid_resolution
                
                gauss_psf[arm].apply_template_resolution(R)
                logger.info(f'Assuming a template resolution of `{R}` for arm `{arm}`.')

            s = gauss_psf[arm].get_optimal_size(wave)
            logger.info(f'Optimal kernel size for PSF in arm `{arm}` is {s}.')

            pca_psf[arm] = PcaPsf.from_psf(gauss_psf[arm], wave, size=s, truncate=self.PCA_TRUNCATE)

        return gauss_psf, pca_psf

    def __tempfit_load_filters(self, context):

        filters = defaultdict(dict)
        if context.config.photometry is not None:
            for band, photometry in context.config.photometry.items():
                if photometry.filter_path is not None:
                    fn = os.path.expandvars(photometry.filter_path)
                    if not os.path.isfile(fn):
                        raise FileNotFoundError(f'Filter file `{fn}` for band `{band}` not found.')
                    else:
                        f = Filter()
                        f.read(fn)
                        f.trim(tol=context.config.tempfit.filter_cutoff)
                        f.calculate_wave_eff()
                        filters[photometry.instrument][band] = f
                        logger.info(f'Using filter curve `{fn}` for band `{band}`.')
                else:
                    raise ValueError(f'No filter path specified for band `{band}` in photometry config.')

        # TODO: here we automatically try to figure out which model grid to use for
        #       calculating synthetic magnitudes based on the filter wavelength coverage.
        #       We could add an option to the config to specify the grid paths for each filter instead.

        # For each filter, look up the model grid that covers the filter wavelength range
        grids = defaultdict(dict)
        for instrument in filters:
            for band, f in filters[instrument].items():
                found = False

                # It there is a grid specifically for synthetic magnitudes, use that
                # TODO: consider preferring a tempfit grid when it covers the filter wavelength range.
                if context.state.synthmag_grid is not None:
                    grid = context.state.synthmag_grid
                    wave, _, _ = grid.get_wave()
                    if wave[0] < f.wave[0] and f.wave[-1] < wave[-1]:
                        found = True
                    else:
                        grid = None
                else:
                    for arm, grid in context.state.tempfit_grids.items():
                        wave, _, _ = grid.get_wave()
                        if wave[0] < f.wave[0] and f.wave[-1] < wave[-1]:
                            found = True
                            break

                if found:
                    grids[instrument][band] = grid
                else:
                    grids[instrument][band] = None
                    logger.warning(f'No template grid covers the wavelength range {f.wave[[0, -1]]} of filter `{f.name}`.')

        return filters, grids
    
    #endregion
    #region Validate data

    def validate_data(self, context):
        """
        """

        spectra = context.state.tempfit_spectra

        # Make sure that the bit flags are the same for all spectra
        # TODO: any more validation here?
        mask_flags = None
        for arm in spectra:
            for s in spectra[arm]:
                if s is not None:
                    if mask_flags is None:
                        mask_flags = s.mask_flags
                    elif mask_flags != s.mask_flags:
                        logger.warning('Mask flags are not the same for all spectra.')

        # TODO: verify metadata
        # TODO: warn about low SNR spectra

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)
    
    #region Preprocess

    def preprocess(self, context):

        # TODO: We can do heliocentric correction here but this is supposed to be done
        #       by the 2d pipeline. Extend it to allow for reading velocities from the
        #       config file to combine spectra of binary stars from different epochs.

        vcorr = context.config.tempfit.vcorr

        if vcorr is not None and vcorr.from_frame is not None and vcorr.to_frame is not None:
            self.__calculate_vcorr(context)
            self.__apply_vcorr(context)
            logger.info('Velocity correction applied.')
        else:
            logger.info('Velocity correction is set to `None`, skipping corrections.')
        
        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    def __calculate_vcorr(self, context):

        location = EarthLocation.of_site(context.config.tempfit.vcorr.site)

        obs_time = { v: t for v, t in zip(
            context.config.target.observations.visit,
            context.config.target.observations.obsTime) }

        ra = context.config.target.ra * u.deg
        dec = context.config.target.dec * u.deg
        coords = SkyCoord(ra=ra, dec=dec, frame='icrs')

        def eval_vcorr(frame, t0):
            if frame is None or frame == '':
                correction = 0.0
            elif frame == 'observed':
                correction = 0.0
            else:
                correction = Astro.v_corr(frame, ra, dec, time=t0, location=location)

            return correction

        velocity_correction = {}

        for i, visit, identity, observation in context.config.enumerate_visits():
            t0 = Time(obs_time[visit], format='isot', scale='utc')
            from_correction = eval_vcorr(context.config.tempfit.vcorr.from_frame, t0)
            to_correction = eval_vcorr(context.config.tempfit.vcorr.to_frame, t0)

            # Calculate the correction in terms of Doppler shift
            velocity_correction[visit] = to_correction - from_correction

        context.state.tempfit_vcorr = velocity_correction

    def __apply_vcorr(self, context):
        # Apply the velocity correction for each spectrum
        for arm in context.state.tempfit_spectra:
            for s in context.state.tempfit_spectra[arm]:
                if s is not None:
                    # Apply the correction to the spectrum
                    s.apply_v_corr(v_corr=context.state.tempfit_vcorr[s.identity.visit])
    
    #endregion
    #region Run

    def guess(self, context):
        # Guess initial parameter in two steps. First guess initial RV by cross-correlating
        # with a fixed template using obs-frame only, then, if broadband fluxes are available, guess T_eff
        
        # Guess RV using the full mask in observed frame, ie. RV = 0
        context.state.tempfit.wave_include = context.pipeline.normalize_wave_intervals(
            context.config.tempfit.wave_include,
            frame = 'both',
            rv = 0.0
        )
        context.state.tempfit.wave_exclude = context.pipeline.normalize_wave_intervals(
            context.config.tempfit.wave_exclude,
            frame = 'both',
            rv = 0.0
        )

        # Generate the initial state for the fitting and guess the unknown parameters
        context.state.tempfit_state = context.state.tempfit.init_state(
            context.state.tempfit_spectra,
            fluxes=context.state.tempfit_fluxes)

        # The flags of the state are carried over to the results
        context.state.tempfit_state.flags |= context.state.tempfit_photometry_flags

        # Guess T_eff if a broadband color is available
        if not context.state.tempfit_photometry_flags & TempFitFlag.NOCOLOR:
            self.__guess_T_eff(context)

        # Guess RV
        self.__guess_rv(context)

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    def __guess_rv(self, context):
        # Guess initial RV with a fixed template.

        context.state.tempfit_state, _, _ = context.state.tempfit.guess_rv_ml(
            context.state.tempfit_state,
            method='max')

        # Update the initial parameters to the best guess
        if context.state.tempfit_state.rv_guess is not None:
            context.state.tempfit_state.rv_0 = context.state.tempfit_state.rv_guess
        # if context.state.tempfit_state.params_guess is not None:
        #     context.state.tempfit_state.params_0 = context.state.tempfit_state.params_guess

        # Limit the rv range around the best guess
        if context.state.tempfit_state.rv_guess is not None:
            context.state.tempfit_state.rv_bounds = self.__limit_bounds(
                context.state.tempfit_state.rv_bounds,
                context.state.tempfit_state.rv_guess,
                context.config.tempfit.RV_guess_bounds)

            self.__update_wave_mask(context, context.state.tempfit_state.rv_guess)

    def __guess_T_eff(self, context):
        # Guess T_eff using the broadband fluxes.

        context.state.tempfit_state, _, _, good = \
            context.state.tempfit.guess_T_eff_ml(
                context.state.tempfit_state,
                method='max')
        
        # Update the initial parameters to the best guess
        if context.state.tempfit_state.params_guess is not None and \
            'T_eff' in context.state.tempfit_state.params_guess and \
            context.state.tempfit_state.params_guess['T_eff'] is not None:
            
            T_eff_guess = context.state.tempfit_state.params_guess['T_eff']

            context.state.tempfit_state.params_0['T_eff'] = T_eff_guess

            # Limit the T_eff range around the best guess, if the guessed value is good
            if good:
                context.state.tempfit_state.params_bounds['T_eff'] = self.__limit_bounds(
                    context.state.tempfit_state.params_bounds['T_eff'],
                    T_eff_guess,
                    context.config.tempfit.T_eff_guess_bounds)

            # # Do not go too low in temperature
            # # TODO: check if this works well for M dwarfs
            # context.state.tempfit_state.params_0['T_eff'] = min(4250, T_eff_guess)

    def __limit_bounds(self, bounds, guess, guess_bounds):
        # Limit the bounds of a parameter to `guess_bounds`, which are relative to the initial guess.
        if guess_bounds is None:
            return bounds

        lower, upper = guess + guess_bounds[0], guess + guess_bounds[1]
        if bounds is not None and bounds[0] is not None:
            lower = max(lower, bounds[0])
        if bounds is not None and bounds[1] is not None:
            upper = min(upper, bounds[1])

        return (lower, upper)

    def __update_wave_mask(self, context, rv):
        # Update the masks to match the best guess RV
        context.state.tempfit.wave_include = context.pipeline.normalize_wave_intervals(
            context.config.tempfit.wave_include,
            frame = 'both',
            rv = rv
        )
        context.state.tempfit.wave_exclude = context.pipeline.normalize_wave_intervals(
            context.config.tempfit.wave_exclude,
            frame = 'both',
            rv = rv
        )
    
    def run(self, context):
        # TODO: add parameters to config to control the fitting procedure
        # TODO: add MCMC

        # Run the maximum likelihood fitting with the Nelder-Mead method first. Keep the result even
        # if the optimizer fails because we need at least something to start from. In this case, the
        # flag BADCONVERGE is set unless the next step succeeds.
        context.state.tempfit_results, context.state.tempfit_state = context.state.tempfit.run_ml(
            context.state.tempfit_state,
            method='Nelder-Mead')

        context.state.tempfit_state.rv_0 = context.state.tempfit_results.rv_fit
        context.state.tempfit_state.params_0 = context.state.tempfit_results.params_fit
        self.__update_wave_mask(context, context.state.tempfit_results.rv_fit)

        # Nelder-Mead only has to get close to the best fit, for which linear interpolation is good enough
        # and faster. From here on, including coadding and chemfit, use the method set in the config.
        context.state.tempfit.template_interpolation = context.config.tempfit.template_interpolation
        context.state.tempfit.template_cubic_params = context.config.tempfit.template_cubic_params

        # Refine the maximum likelihood fitting with the gradient method, but keep the previous
        # result if it fails, unless log L is better
        context.state.tempfit_results, context.state.tempfit_state = context.state.tempfit.run_ml(
            context.state.tempfit_state,
            method='gradient',
            keep_failed=False)

        context.state.tempfit_state.rv_0 = context.state.tempfit_results.rv_fit
        context.state.tempfit_state.params_0 = context.state.tempfit_results.params_fit
        self.__update_wave_mask(context, context.state.tempfit_results.rv_fit)
        
        # Polish the result with further optimizing as a function of RV only
        context.state.tempfit_results, context.state.tempfit_state = context.state.tempfit.polish_rv_ml(
            context.state.tempfit_state)

        context.state.tempfit_state.rv_0 = context.state.tempfit_results.rv_fit
        context.state.tempfit_state.params_0 = context.state.tempfit_results.params_fit
        self.__update_wave_mask(context, context.state.tempfit_results.rv_fit)

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    def calculate_error(self, context):

        # Calculate the covariance matrix of rv and the template parameters. The errors of the
        # parameters are updated from the diagonal.
        context.state.tempfit_results, context.state.tempfit_state = \
            context.state.tempfit.calculate_cov_ml(context.state.tempfit_state)

        # If there is no covariance matrix, fall back to the errors of the individual parameters
        if (context.state.tempfit_state.flags & TempFitFlag.BADCOV) != 0:
            logger.warning('The covariance matrix is not available, calculating the uncorrelated errors of the parameters instead.')

            context.state.tempfit_results, context.state.tempfit_state = \
                context.state.tempfit.calculate_error_ml(context.state.tempfit_state)

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    def finish(self, context):

        context.state.tempfit_results, context.state.tempfit_state = \
            context.state.tempfit.finish_ml(context.state.tempfit_state)

        # Append the correction model to the spectra and apply the correction to
        # the observed flux (pull the observations to the templates).

        # TODO: maybe bring out parameters for 'match' and 'apply_correction' to make them configurable
        #       or just let applying the correction in the coadd step.

        context.state.tempfit_spectra, _ = context.state.tempfit.append_corrections_and_templates(
            context.state.tempfit_state,
            context.state.tempfit_spectra, None,
            context.state.tempfit_results.rv_fit,
            context.state.tempfit_results.params_fit,
            context.state.tempfit_results.a_fit,
            match='template',                       # Pull flux to templates instead of pulling templates to observations
            apply_correction=False
        )

        # Append the best fit parameters to the spectra
        context.pipeline.append_spectra_params(context.state.tempfit_spectra, context.state.tempfit_results)

        # Append extra mask flags based on the configuration
        context.pipeline.add_spectra_extra_mask_flags(context.state.tempfit_spectra, context.config.tempfit.mask_flags_extra)

        # Configure the mask bits to be used by the template fitting models
        # Bit values for flags are defined in spectra. Get bits from first available spectrum.
        # Assume all spectra have the same bit definitions
        context.state.tempfit_mask_bits_exclude = context.pipeline.get_mask_bits(
            context.state.tempfit_spectra,
            [ context.config.tempfit.mask_flag_tempfit_exclude ]
        )

        context.state.tempfit_mask_bits_bad_flux_model = context.pipeline.get_mask_bits(
            context.state.tempfit_spectra,
            [ context.config.tempfit.mask_flag_bad_flux_model ]
        )

        # Set the new mask bits of the temp-fitted spectra. The two bits are:
        # - pixels excluded from template fitting
        # - pixels where the flux model cannot be trusted
        for arm, ei, mi, spec in context.state.tempfit.enumerate_spectra(
            context.state.tempfit_spectra,
            per_arm=False, per_exp=False,
            include_none=False,
            include_masked=False,
            mask_bits=context.state.tempfit.mask_bits
        ):

            if context.state.tempfit_state.pp_spec[arm][ei] is None:
                # The entire exposure was left out of the fit, there is no flux model
                spec.append_mask(
                    np.full(spec.wave.shape, False),
                    mask_bits=context.state.tempfit_mask_bits_exclude | context.state.tempfit_mask_bits_bad_flux_model)
                continue

            # Set the mask bit for pixels excluded from template fitting
            spec.append_mask(
                context.state.tempfit_state.pp_spec[arm][ei].mask,
                mask_bits=context.state.tempfit_mask_bits_exclude)

            # Set the mask bit for pixels outside the range where the flux model can be trusted
            spec.append_mask(
                context.state.tempfit.get_model_mask(context.state.tempfit_state, arm, ei),
                mask_bits=context.state.tempfit_mask_bits_bad_flux_model)

        if context.trace is not None:
            context.trace.on_tempfit_finish_fit(
                context.state.tempfit_spectra,
                mask_bits=context.state.tempfit_mask_bits_exclude)

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)
    
    #endregion
    #region Log L map

    def map_log_L(self, context):

        # TODO: bring out parameters: params, ranges

        # Generate a map of log L around the best fit values
        if not context.config.tempfit.map_log_L:
            logger.info('Log L map is disabled, skipping step.')
            return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

        params = context.state.tempfit_results.params_fit
        params_free = context.state.tempfit.determine_free_params(context.state.tempfit.params_fixed)

        params_map = []        
        params_bounds = {}
        for p, step in zip(['M_H', 'T_eff', 'log_g'], [0.5, 500, 1.0]):
            if p in params_free:
                params_map.append(p)
                params_bounds[p] = [params[p] - step, params[p] + step]

        if len(params_map) >= 2:
            for i in range(len(params_map) - 1):
                pb = {
                    params_map[i]: params_bounds[params_map[i]],
                    params_map[i + 1]: params_bounds[params_map[i + 1]]
                }
                pf = { p: v for p, v in params.items() if p not in pb }

                context.state.tempfit.map_log_L(
                    context.state.tempfit_state,
                    context.state.tempfit_spectra,
                    size=10,
                    rv=context.state.tempfit_results.rv_fit,
                    params_fixed=pf,
                    params_bounds=pb,
                    squeeze=True)

        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    #endregion
    #region Cleanup
    
    def cleanup(self, context):
        # TODO: free up memory after tempfit
        return PipelineStepResults(success=True, skip_remaining=False, skip_substeps=False)

    #endregion