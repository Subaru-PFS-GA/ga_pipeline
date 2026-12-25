import numpy as np

from pfs.ga.pfsspec.core.obsmod.psf import GaussPsf, PcaPsf
from pfs.ga.pfsspec.stellar.grid.gk2025 import GK2025Spectrum

from ..setup_logger import logger

try:
    from chemfit import ChemFit, LocalFit, LocalGrid
except ImportError as e:
    logger.warning(f'Failed to import chemfit: {e}')
    ChemFit = None
    LocalFit = None
    LocalGrid = None

class LocalFitWrapper(LocalFit):
    """
    Implements a wrapper around the original localfit to reuse the
    kernel convolution and resampling from the tempfit library.
    """

    PCA_TRUNCATE = 8

    def __init__(self, tempfit, tempfit_state, chemfit_spectra, model_resolution, gauss_psf):
        super().__init__()

        self.tempfit = tempfit
        self.tempfit_state = tempfit_state
        self.chemfit_spectra = chemfit_spectra
        self.model_resolution = model_resolution
        self.gauss_psf = gauss_psf
        self.pca_psf = None

    def simulate_observation(self, wave, flux, detector_wl = None, mask_unmodelled = True, clip = 5, combine = True):
        """
        Simulate an observation using the tempfit kernel convolution and resampling.

        Arguments:
        ----------
        wave : array-like
            Wavelength grid of the input flux.
        flux : array-like
            Input flux to simulate.
        detector_wl : array-like, optional
            Detector wavelength grid for resampling.
        mask_unmodelled : bool, optional
            Whether to mask wavelengths outside the modelled range.
        clip : float, optional
            Clipping threshold for the simulation.
        combine : bool, optional
            Whether to combine the simulated flux with the detector grid.
        """

        # Fallback
        # return super().simulate_observation(
        #     wave, flux,
        #     detector_wl = detector_wl,
        #     mask_unmodelled = mask_unmodelled,
        #     clip = clip,
        #     combine = combine)

        if self.model_resolution is None:
            # Calculate the model resolution from the wavelength grid.
            self.model_resolution = np.round((wave[:-1] / np.diff(wave)).mean(), 3)

        if self.pca_psf is None:
            self.pca_psf = {}
            for arm in self.gauss_psf:
                self.pca_psf[arm] = self.__process_psf(arm, self.gauss_psf[arm], wave, self.model_resolution)

        # Create a pfsspec template spectrum for each arm
        templates = {}
        for arm in self.chemfit_spectra:
            temp = GK2025Spectrum()
            temp.wave = wave
            temp.flux = flux
            templates[arm] = temp

        # Process the template to match the observations. We use chemfit_spectra
        # as the input spectra instead of tempfit_state.pp_spec because chemfit_spectra
        # are already in air.
        # NOTE: this call ignores detector_wl and uses the wave grid from chemfit_spectra
        self.tempfit.cache_templates = False
        self.tempfit.push_down_convolution = False
        pp_temp = self.tempfit.preprocess_templates(
            self.tempfit_state,
            self.chemfit_spectra,
            templates,
            rv = 0,
            ebv = None,
            psf = self.pca_psf)

        # Create dict of arrays for each arm
        detector_wl = {}
        detector_flux = {}
        for arm in pp_temp:
            detector_wl[arm] = pp_temp[arm][0].wave
            detector_flux[arm] = pp_temp[arm][0].flux * self.tempfit_state.temp_norm

        if combine:
            return self.combine_arms(detector_wl, detector_flux)
        else:
            return detector_wl, detector_flux

    def __process_psf(self, arm, gauss_pfs, wave, model_resolution):
        # Update the kernel size based on the resolution of the model grid
        # Gauss PSF uses sigma internally, grid resolution is l / dl
        if model_resolution is not None:
            gauss_pfs.apply_template_resolution(model_resolution)
            logger.info(f'Assuming a template resolution of `{model_resolution}` for arm `{arm}`.')

        s = gauss_pfs.get_optimal_size(wave)
        logger.info(f'Optimal kernel size for PSF is {s}.')

        return PcaPsf.from_psf(gauss_pfs, wave, size=s, truncate=self.PCA_TRUNCATE)