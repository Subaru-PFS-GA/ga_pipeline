import numpy as np

from pfs.ga.pfsspec.core import Physics

from ..setup_logger import logger

try:
    from chemfit.modelgridbase import ModelGridBase
except ImportError as e:
    logger.warning(f'Failed to import chemfit: {e}')
    ModelGridBase = object


class KuruczTorchGrid(ModelGridBase):
    """
    Drop-in replacement for chemfit's LocalGrid that obtains the null spectra
    and the abundance response functions from a kurucz-torch spectrum service
    (`kurucz.service`) instead of running BasicATLAS/PyTLAS locally.

    The division of work follows LocalGrid:

    * `read_grid_model()` computes the null spectrum (a base spectrum on the
      service, with the fitted elements as its abundance elements) and returns
      the continuum-normalized null flux. The base spectrum handle, the
      continuum and an empty response cache go into `meta`.
    * `preprocess_grid_model()` is called by ModelGridInterpolator on every
      access (the abundances are virtual degrees of freedom). It requests the
      missing response functions on the `settings['abun']` grid from the
      service in one batch, caches them in `meta`, interpolates them linearly
      and adds them to the null flux.
    * `delete_grid_model()` releases the base spectrum on the service.

    The responses are frozen-continuum differences of the normalized flux,
    which is what LocalGrid computes too (`spectrum[3] - null_line` on the
    element mask).
    """

    # Relationship between VTURB and LOGG based on DEIMOS spectra from Gerasimov+2026
    # (same as LocalGrid.VTURB_LOGG, passed to the service as extra_vturb)
    VTURB_LOGG = lambda logg: 2.792 * np.exp(-0.241 * logg -0.118)

    # chemfit grid axis -> axis of the BasicATLAS restart grid on the service
    AXIS_MAP = {
        'teff': 'T_eff',
        'logg': 'log_g',
        'zscale': 'M_H',
        'alpha': 'a_M',
        'carbon': 'C',
    }

    def __init__(self, localfit, generator=None,
                 service_air_wavelengths=False,
                 vturb=0.0,
                 lease=None):
        """
        Parameters
        ----------
        localfit : LocalFit
            The LocalFit (LocalFitWrapper) instance that owns this grid. Its
            settings are shared with the grid.
        generator : kurucz.service.SpectrumGenerator
            Client of the kurucz-torch spectrum service (RemoteGenerator or
            LocalGenerator).
        service_air_wavelengths : bool
            Whether the service returns air wavelengths (the model setup's
            `instrument_options.air_wavelengths`). The service description
            does not report it, so it must be given here.
        vturb : float
            Microturbulence of the synthesis [km/s] replacing the atmosphere's
            (`SpectrumParams.vturb`). The BasicATLAS deck uses 0; the
            logg-dependent value goes into `extra_vturb` (SYNTHE's TURBV),
            as in LocalGrid.
        lease : float or None
            Seconds the service keeps a base model after the last request;
            None: the service's default.
        """

        if generator is None:
            raise ValueError('KuruczTorchGrid needs a kurucz.service.SpectrumGenerator')

        # Same as LocalGrid: share the settings dict with localfit
        self.settings = localfit.settings
        self.localfit = localfit
        self.generator = generator
        self.service_air_wavelengths = service_air_wavelengths
        self.vturb = vturb
        self.lease = lease

        # LocalFit removes these at the end if settings['clean_scratch'] is set
        self.scratch_files = []

        # Service description, filled in by read_grid_dimensions()
        self.description = None

        # Base spectra alive on the service, by id(), so free_memory() can
        # release those the interpolator did not
        self._bases = {}

    def free_memory(self, clear_linelist, clear_PyTLAS = True):
        """
        Called by LocalFit between and after chemfit runs. Release the base
        spectra held by the service.

        Parameters
        ----------
        clear_linelist : bool
            True at the end of the full localfit run.
        clear_PyTLAS : bool
            Kept for signature compatibility with LocalGrid; unused.
        """

        # The interpolator normally releases its models in __del__, via
        # delete_grid_model(). Release whatever is left.
        for base in list(self._bases.values()):
            self.__release(base)
        self._bases = {}

    def read_grid_dimensions(self):
        """
        Return a placeholder grid centered on `settings['gridfit_params']` with
        grid points from `settings['gridfit_offsets']`, clipped to the parameter
        ranges reported by the service.

        Returns
        -------
        dict
            Dictionary of lists, keyed by grid axis names.
        """

        gridfit_params = self.settings['gridfit_params']
        if isinstance(gridfit_params, bool) or set(gridfit_params.keys()) != set(KuruczTorchGrid.AXIS_MAP.keys()):
            raise ValueError('Provide stellar parameters inferred from GRIDFIT (teff,logg,zscale,alpha,carbon) in settings[\'gridfit_params\']')

        self.description = self.generator.describe()
        param_ranges = self.description.param_ranges

        # The fitted elements must be allowed by the service (empty: any)
        allowed = tuple(self.description.abundance_elements)
        if len(allowed) > 0:
            missing = [e for e in self.settings['elements'] if e not in allowed]
            if len(missing) > 0:
                raise ValueError(f'The spectrum service cannot compute responses for {missing}')

        # The PSF correction in LocalFitWrapper assumes this resolution
        R = self.description.resolving_power
        if R is not None and getattr(self.localfit, 'model_resolution', None) not in (None, R):
            logger.warning(f'The model resolution of localfit ({self.localfit.model_resolution}) differs '
                           f'from the resolving power of the spectrum service ({R}).')

        # Set up the grid points, same as LocalGrid but with the ranges of the service
        grid = {}
        for param, value in gridfit_params.items():
            low, high = param_ranges[KuruczTorchGrid.AXIS_MAP[param]]
            if value < low or value > high:
                raise ValueError(f'GRIDFIT parameter {param}={value} is outside the range of the '
                                 f'spectrum service [{low}, {high}]')

            if param not in self.settings['gridfit_offsets']:
                grid[param] = np.array([value])
            else:
                points = value + np.array(self.settings['gridfit_offsets'][param], dtype=float)
                points = np.unique(np.clip(points, low, high))
                if np.min(points) > value or np.max(points) < value:
                    raise ValueError(f'The configured gridfit offsets for {param} do not accommodate the initial value')
                grid[param] = points

        logger.info(f'Using kurucz-torch spectrum service {self.description.model_setup_name} '
                    f'({self.description.model_setup_id}), library version {self.description.library_version}')

        return grid

    def read_grid_model(self, params, grid):
        """
        Compute the null spectrum at a grid point using the service.

        Parameters
        ----------
        params : dict
            Stellar parameters that define the model grid point.
        grid : dict
            Model grid dimensions, previously obtained with `read_grid_dimensions()`.

        Returns
        -------
        wl : array_like
            Model wavelengths in A (air).
        flux : array_like
            Null spectrum flux.
        meta : dict
            Base spectrum handle, null line/continuum flux and the response
            function cache used by `preprocess_grid_model()`.
        """

        # Imported here so that importing pfs.ga.pipeline.chemfit does not need torch
        from kurucz.spectrum import SpectrumParams

        model_indices = tuple([list(grid[param]).index(params[param]) for param in sorted(list(params.keys()))])

        # Chemistry of the null spectrum: the atmosphere's (zscale, alpha, carbon)
        # plus the initial abundance offsets of the fitted elements. The service
        # takes the offsets relative to the atmosphere, which is what LocalGrid's
        # null_abun - gridfit_abun is.
        elements = list(self.settings['elements'])
        null_offsets = {
            element: float(self.settings['initial_abundance_offsets'].get(element, 0.0))
            for element in elements
        }

        stellar_params = {
            KuruczTorchGrid.AXIS_MAP[param]: float(params[param])
            for param in KuruczTorchGrid.AXIS_MAP
        }

        spectrum_params = SpectrumParams(
            abundance_offsets = {e: v for e, v in null_offsets.items() if v != 0.0},
            vturb = self.vturb,
            extra_vturb = float(KuruczTorchGrid.VTURB_LOGG(params['logg'])),
        )

        logger.info(f'({model_indices}) Computing null-spectrum with kurucz-torch at {stellar_params}')
        base = self.generator.compute_spectrum(
            stellar_params,
            spectrum_params,
            outputs = ('wave', 'flux', 'cont'),
            normalized = True,
            abundance_elements = elements,
            lease = self.lease,
        )
        self._bases[id(base)] = base
        logger.info(f'({model_indices}) Null-spectrum computed!')

        wl = self.__get_wavelength(base.wave)

        meta = {
            'model_indices': model_indices,
            'base': base,
            'null_offsets': null_offsets,
            'null_line': np.asarray(base.flux, dtype=np.float64),
            'null_cont': np.asarray(base.cont, dtype=np.float64),
            # element -> {abun grid value -> (pixel index, normalized flux difference)}
            'response': {element: {} for element in elements},
        }

        return wl, meta['null_line'], meta

    def delete_grid_model(self, meta):
        """
        Release the base spectrum held by the service when the interpolator
        drops the model. Must not raise.

        Parameters
        ----------
        meta : dict
            Model metadata, as returned by `read_grid_model()`.
        """

        base = meta.pop('base', None)
        if base is not None:
            self._bases.pop(id(base), None)
            self.__release(base)

    def preprocess_grid_model(self, wl, flux, params, meta):
        """
        Apply the abundance response functions to the null spectrum. Missing
        response functions are requested from the service.

        Parameters
        ----------
        wl : array_like
            Model wavelengths in A, as returned by `read_grid_model()`.
        flux : array_like
            Model flux; unused, replaced by the null flux stored in `meta`.
        params : dict
            Model parameters, including the virtual abundance degrees of freedom.
        meta : dict
            Model metadata, as returned by `read_grid_model()`.

        Returns
        -------
        flux : array_like
            Flux with the response functions applied, sampled on `wl`.
        """

        abun = np.asarray(self.settings['abun'], dtype=float)
        flux = meta['null_line'].copy()

        # Bracketing abundance grid values for each element, as in LocalGrid
        sides = {}
        to_compute = {}
        for element in self.settings['elements']:
            value = float(params[element])
            if value < abun[0] or value > abun[-1]:
                raise ValueError(f'Abundance {element}={value} is outside the response grid [{abun[0]}, {abun[-1]}]')

            i = int(np.searchsorted(abun, value))
            if abun[i] == value:
                sides[element] = [float(abun[i])]
            else:
                sides[element] = [float(abun[i - 1]), float(abun[i])]

            missing = [a for a in sides[element] if a not in meta['response'][element]]
            if len(missing) > 0:
                to_compute[element] = missing

        # Compute the missing responses in one request
        if len(to_compute) > 0:
            self.__compute_responses(meta, to_compute)

        # Assemble the spectrum
        for element, s in sides.items():
            if len(s) == 1:
                idx, resp = meta['response'][element][s[0]]
                flux[idx] += resp
            else:
                w = (float(params[element]) - s[0]) / (s[1] - s[0])
                idx_lo, resp_lo = meta['response'][element][s[0]]
                idx_hi, resp_hi = meta['response'][element][s[1]]
                flux[idx_lo] += (1.0 - w) * resp_lo
                flux[idx_hi] += w * resp_hi

        # Apply continuum
        if not self.settings['fit_normalized']:
            flux *= meta['null_cont']

        return flux

    def __compute_responses(self, meta, to_compute):
        """
        Request the responses at the abundance grid values in `to_compute`
        (element -> list of grid values) and store them in `meta['response']`.
        """

        # The grid values are relative to the atmosphere's chemistry, the shifts
        # are relative to the base spectrum, which already has the initial offsets.
        shifts = {
            element: [round(a - meta['null_offsets'][element], 9) for a in values]
            for element, values in to_compute.items()
        }

        n = sum(len(v) for v in to_compute.values())
        logger.info('({}) Computing {} response function{} ({})'.format(
            meta['model_indices'], n, 's' if n > 1 else '',
            ','.join(f'{e}={a}' for e, values in to_compute.items() for a in values)))

        responses = self.generator.compute_abundance_responses(
            meta['base'],
            shifts,
            outputs = ('flux',),
            difference = True,
        )

        # The responses come back in the order of the request
        responses = iter(responses)
        for element, values in to_compute.items():
            for a in values:
                r = next(responses)
                idx = KuruczTorchGrid._window_pixels(r.windows)
                meta['response'][element][a] = (idx, np.asarray(r.flux[idx], dtype=np.float64))

        logger.info(f'({meta["model_indices"]}) Response functions computed!')

    def __get_wavelength(self, wave_nm):
        """
        Convert the wavelengths of the service (nm, vacuum unless the model setup
        asks for air) to what chemfit expects (A, air if `settings['air_wl']`).
        """

        wl = np.asarray(wave_nm, dtype=np.float64) * 10.0
        air_wl = self.settings.get('air_wl', False)

        if air_wl and not self.service_air_wavelengths:
            wl = Physics.vac_to_air(wl)
        elif not air_wl and self.service_air_wavelengths:
            raise NotImplementedError('The spectrum service returns air wavelengths but chemfit is configured for vacuum')

        return wl

    def __release(self, base):
        """Release a base spectrum on the service, never raise."""

        try:
            self.generator.release(base)
        except Exception as e:
            logger.warning(f'Failed to release base spectrum on the kurucz-torch service: {e}')

    @staticmethod
    def _window_pixels(windows):
        """Pixel indices of a list of (offset, length) windows."""

        if len(windows) == 0:
            return np.zeros(0, dtype=np.int64)

        return np.concatenate([np.arange(o, o + l, dtype=np.int64) for o, l in windows])
