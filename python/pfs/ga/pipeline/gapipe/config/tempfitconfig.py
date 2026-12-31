from typing import Dict, List, Union, Optional

from pfs.ga.common.config import Config
from pfs.ga.pipeline.gapipe.config.vcorrconfig import VCorrConfig

from .vcorrconfig import VCorrConfig

class TempFitConfig(Config):
    """
    Configuration class for the RV fit step of the pipeline

    Parameters
    ----------
    fit_arms: list of str
        List of arm names to fit the RV for.
    require_all_arms: bool
        Require all arms to run the fitting. If False, a subset of the arms can be used.
    model_grid_path: str
        Path to the model grid files. Use {arm} for wildcard.
    model_grid_resolution: float or dict
        If float, the resolution to use for all arms. If dict, a dictionary of arm
    model_grid_args: dict
        Extra arguments to pass to the model grid. Use this to limit the parameter space.
    model_grid_mmap: bool
        Memory map the model grid files. Only works on supported file systems.
    model_grid_preload: bool
        Preload the model grid into memory. Requires large memory.
    template_interpolation: str
        Interpolation method of the templates, 'linear' or 'cubic', used after the Nelder-Mead
        optimization. The initial guesses and Nelder-Mead always use linear interpolation.
    template_cubic_params: list of str
        Template parameters to use cubic interpolation along, linear along the rest. None means all
        parameters. Only used when `template_interpolation` is 'cubic'.
    T_eff_guess_bounds: list of float
        Limits of T_eff during the fit relative to the initial guess, in K, such as [-250, 250].
        These are in addition to the limits of the parameter in `tempfit_args`. None means no
        additional limits. Ignored when T_eff cannot be guessed and the fit starts from the mean T_eff.
    RV_guess_bounds: list of float
        Limits of RV during the fit relative to the initial guess, in km/s, such as [-100, 100].
        These are in addition to the limits of `rv` in `tempfit_args`. None means no additional limits.
    psf_path: str
        Path to the line spread function files. Use {arm} for wildcard.
    fit_photometry: bool
        Fit the photometry in addition to the spectra.
    filter_cutoff: float
        Broadband filter throughput cut-off to use when calculating synthetic magnitudes.
    mask_flags_exclude: list of str
        List of flags to treat as masked pixels. Combined with logical or.
    mask_flags_norm: list of str
        List of flags to treat as masked pixels when calculating the relative flux scale
        of the exposures. Combined with logical or.
    fiber_status_include: list of str
        Only use the exposures with these fiber statuses, the rest is left out from template
        fitting and coadding. Exposures with unknown fiber status are used.
    min_unmasked_pixels: int
        Minimum number of unmasked pixels required to run the fitting.
    vcorr: VCorrConfig
        Velocity correction configuration.
    correction_model: str
        Correction model to use. Either 'fluxcorr' or 'contnorm'.
    correction_model_args: dict
        Arguments of the correction model. For 'fluxcorr', `flux_corr_degree` is either a
        single value used for all arms or, when `flux_corr_per_arm` is True, a dictionary
        with a value for each arm.
    extinction_model: str
        Extinction model to use. 'ccm89', 'fm07' etc.
    """

    def __init__(
            self,
            vcorr: VCorrConfig = VCorrConfig(),
        ):

        # TempFit global parameters
        
        # List of arms to attempt to fit
        self.fit_arms = [ 'b', 'm', 'n' ]

        # Require all arms to run fit
        self.require_all_arms = True
        
        # Map log likelihood over the model grid, expensive but useful for debugging
        self.map_log_L = False

        # Template grid path, str or dict, use {arm} for wildcard
        self.model_grid_path = None
        
        # Model grid resolution, float or dict, use {arm} for wildcard
        self.model_grid_resolution = None

        # Extra arguments to model grid, such as parameter limits
        self.model_grid_args = None
        
        # Memory map model grid files (only on supported file systems)
        # Only works with uncompressed HDF5 files, falls back to lazy-loading if mmap fails
        self.model_grid_mmap = True
        
        # Preload model grids into memory (requires large memory, not worth it)
        self.model_grid_preload = False

        # Template grid for calculating synthetic magnitudes when fitting photometry
        # and the model grids for the spectroscope arms are not broad enough.
        self.synthmag_grid_path = None
        self.synthmag_grid_args = None
        self.synthmag_grid_mmap = True
        self.synthmag_grid_preload = False

        # Template interpolation after the Nelder-Mead optimization, 'linear' or 'cubic'. Linear interpolation
        # has kinks at the grid points which make the gradient method fail and the parameters stick to the grid.
        self.template_interpolation = 'cubic'

        # Template parameters to use cubic interpolation along
        self.template_cubic_params = [ 'M_H', 'T_eff', 'log_g' ]

        # Limits of T_eff [K] and RV [km/s] during the fit relative to the initial guess, None means only the
        # limits set in `tempfit_args` are used. Most stars are fitted within a few 100 K from the guess but
        # many are not, so T_eff is not limited. Limiting RV prevents noisy spectra from jumping to another peak.
        self.T_eff_guess_bounds = None
        self.RV_guess_bounds = [ -100, 100 ]

        # Line spread function path, use {arm} for wildcard
        self.psf_path = None
        
        # Fit photometry in addition to spectra
        self.fit_photometry = True

        # Broadband filter throughput cut-off to use when calculating synthetic magnitudes
        self.filter_cutoff = 1e-3

        # Additional flags to be defined on the spectra.
        self.mask_flags_extra = {
            20: 'TEMPFIT_EXCLUDE',
            21: 'BAD_FLUXMODEL',
        }

        # Flags to set on coadded spectrum
        self.mask_flag_tempfit_exclude = 'TEMPFIT_EXCLUDE'   # Exclude pixel from template fitting
        self.mask_flag_bad_flux_model = 'BAD_FLUXMODEL'      # Model is not available or cannot be trusted in pixel

        # Flags to treat as masked pixel, combined with logical or.
        self.mask_flags_exclude = [
            'BAD',
            'BAD_FIBERTRACE',
            'BAD_FLAT',
            'BAD_FLUXCAL',
            'BAD_SKY',
            'CR',
            'DETECTED',
            'DETECTED_NEGATIVE',
            'EDGE',
            'FIBERTRACE',
            'INTRP',
            'IPC',
            'NO_DATA',
            'REFLINE',
            'SAT',
            'SUSPECT',
            'UNMASKEDNAN'
        ]

        # Flags to treat as masked pixel when calculating the relative flux scale of the
        # exposures, combined with logical or. Only used when `amplitude_per_exp` is set.
        self.mask_flags_norm = [
            'NO_DATA',
            'BAD',
            'SAT',
            'CR',
            'INTRP',
            'BAD_FLAT',
            'SUSPECT',
            'UNMASKEDNAN'
        ]

        # Fiber statuses to accept, exposures with any other fiber status are left out
        self.fiber_status_include = [ 'GOOD' ]

        # Only fit if there's enough non-masked pixels, otherwise skip
        self.min_unmasked_pixels = 3000

        self.required_products = [ ]
        self.correction_model = None
        self.correction_model_args = {}

        # Wavelength inclusion/exclusion for fitting
        # wave_include and wave_exclude support flexible specifications for rest-frame and observed-frame fitting:
        #   - None: Use all wavelengths (default)
        #   - List of lists: [[wmin, wmax], ...] - Single set of wavelength ranges (applied to observed frame)
        #   - Dict with 'rest' and 'obs' keys: {'rest': [[wmin, wmax], ...], 'obs': [[wmin, wmax], ...]}
        #     Rest-frame wavelengths will be converted to observed-frame based on radial velocity
        self.wave_include: Optional[Union[List[List[float]], Dict[str, List[List[float]]]]] = None
        self.wave_exclude: Optional[Union[List[List[float]], Dict[str, List[List[float]]]]] = None

        # Velocity correction configuration
        self.vcorr = vcorr

        # Correction model to use, either 'fluxcorr' or 'contnorm'. Use 'fluxcorr' for
        # flux correcting the fluxed stellar templates and 'contnorm' to continuum-normalize the
        # observations when fitting with normalized templates.
        # self.required_products = [ 'PfsSingle' ]
        # self.correction_model = 'fluxcorr'
        # self.correction_model_args = {
        #     'flux_corr': True,
        #     'flux_corr_degree': 10,           # or a value for each arm: { 'b': 10, 'm': 10, 'n': 10 }
        #     'flux_corr_per_arm': True,
        #     'flux_corr_per_exp': True,
        # }

        # TODO: Example configuration with `contnomr`, which currently has no arguments
        # self.required_products = [ 'PfsConfig', 'PfsMerged' ]
        # self.correction_model = 'contnorm'
        # self.correction_model_args = {
        #     'cont_per_arm': True,
        #     'cont_per_exp': True,
        # }

        self.extinction_model = 'default'
        self.extinction_model_args = {
            'ext_type': 'ccm89',
            'R_V': 3.1,
        }

        # Arguments to pass to ModelGridTempFit
        # This is where we can set the parameter priors, etc.
        self.tempfit_args = {
            'amplitude_per_arm': True,
            'amplitude_per_exp': True,

            # The scale of each parameter is its expected error. It is used by the optimizers, as
            # the unit of the derivative steps and to determine if a parameter is at the edge.
            # These values are tuned to S/N ~ 70.

            'M_H': [ -5.0, 0.5 ],
            'M_H_dist': [ 'normal', -1.5, 1.0 ],
            'M_H_scale': 0.05,

            'T_eff': [ 3500, 8000 ],
            'T_eff_dist': [ 'normal', 5500, 1000 ],
            'T_eff_scale': 35,

            # Minimum gap between peak and second peak of log L when guessing T_eff
            'T_eff_peak_gap': 0.5,
            # Minimum distance, in AA, between the peak and the second peak of log L
            'T_eff_peak_distance': 1500,

            'log_g': [ 0.0, 5.0 ],
            'log_g_dist': [ 'normal', 1.5, 2.5 ],
            'log_g_scale': 0.1,

            'a_M': [ -0.8, 1.2 ],
            'a_M_dist': [ 'normal', 0.0, 0.5 ],
            'a_M_scale': 0.05,

            'C': [ -0.4, 0.2 ],
            'C_scale': 0.1,

            'ebv': [ 0.0, 0.025 ],
            'ebv_dist': [ 'normal', 0.01, 0.01 ],
            'ebv_scale': 0.005,
            'ebv_step': 0.01,

            'rv': [ -750, 750 ],
            'rv_scale': 1.0,
            'rv_step': 20,
            'RV_peak_gap': 0.5,
            'RV_peak_distance': 200,

            'resampler': 'interp',              # Resampler to use for resampling model grid
        }

        # TempFit trace args - these control plotting, etc.
        self.trace_args = { }

        super().__init__()
