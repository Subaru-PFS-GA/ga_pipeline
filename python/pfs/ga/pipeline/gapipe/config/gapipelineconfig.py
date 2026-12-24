from typing import Dict, List, Union, Optional
from types import SimpleNamespace

from .repoconfig import RepoConfig
from .gatargetconfig import GATargetConfig
from .photometryconfig import PhotometryConfig
from .tempfitconfig import TempFitConfig
from .chemfitconfig import ChemfitConfig
from .coaddconfig import CoaddConfig

class GAPipelineConfig(RepoConfig):
    """
    Galactic Archeology Spectrum Processing Pipeline configuration.

    Parameters:
    -----------
    target: GATargetConfig
        Galactic Archeology target object configuration.
    photometry: dict
        Dictionary of photometry configurations for each band.
    tempfit: TempFitConfig
        Template fitting configuration.
    coadd: CoaddConfig
        Coaddition configuration.
    chemfit: ChemfitConfig
        Chemical abundance fitting configuration.
    """

    def __init__(self,
                 target: GATargetConfig = GATargetConfig(),
                 photometry: Dict[str, PhotometryConfig] = None,
                 tempfit: TempFitConfig = TempFitConfig(),
                 coadd: CoaddConfig = CoaddConfig(),
                 chemfit: ChemfitConfig = ChemfitConfig()):

        super().__init__()

        # GA target object configuration
        self.target = target

        # Observed magnitudes to use in fluxed template fitting
        self.photometry = photometry
        
        # These values ignore the overlap between arms when the R arm is used
        # TODO: convert these into ArmConfig classes?
        self.arms = { 
            'b': dict(
                wave = [ 3500, 6200 ],
                snr = dict(
                    type = 'quantile',
                    args = dict(
                        q = 0.95,
                        binning = 3,
                    ),
                    mask_flags = [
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
                ),
            ),
            'r': dict(
                wave = [ 6600, 9300 ],
                snr = dict(
                    type = 'quantile',
                    args = dict(
                        q = 0.95,
                        binning = 3,
                    ),
                    mask_flags = [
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
                )
            ),
            'm': dict(
                wave = [ 7050, 8850 ],
                snr = dict(
                    type = 'quantile',
                    args = dict(
                        q = 0.95,
                        binning = 4,
                    ),
                    mask_flags = [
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
                )
            ),
            'n': dict(
                wave = [ 9900, 12600 ],
                snr = dict(
                    type = 'quantile',
                    args = dict(
                        q = 0.95,
                        binning = 3,
                    ),
                    mask_flags = [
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
                )
            ),
        }

        # TODO
        self.ref_mag = 'hsc_g'                  # Reference magnitude
        
        self.tempfit = tempfit
        self.run_tempfit = True

        self.coadd = coadd
        self.run_coadd = True

        self.chemfit = chemfit
        self.run_chemfit = False

        self.trace_args = {
            'figure_output': 'files',           # Save figures to `files`, `memory` or `zip`
            'plot_exposures': None,
            'plot_exposures_spec': {
                # Default plots for individual exposures
                'pfsGA-exposures-full-{id}': dict(
                    plot_flux=True,
                    plot_flux_err=True,
                    plot_mask=True,
                    print_snr=True,
                    auto_limits=True
                ),
                'pfsGA-tempfit-best-corr-{id}': dict(
                    plot_flux=True,
                    plot_flux_model=True,
                    plot_mask=True,
                    apply_flux_corr=True,
                    match_flux='template',
                    normalize_cont=False,
                    auto_limits=True
                ),
            },
            'plot_tempfit': None,
            'plot_tempfit_spec': {
                # Default plots of TempFit results
                'pfsGA-tempfit-best-full-{id}': dict(
                    plot_flux=True,
                    plot_flux_model=True,
                    plot_mask=True,
                    apply_flux_corr=True,
                    match_flux='spectrum',
                    normalize_cont=False,
                    auto_limits=True
                ),
                'pfsGA-tempfit-residuals-{id}': dict(
                    plot_flux=False,
                    plot_flux_model=False,
                    plot_mask=True,
                    plot_flux_residual=True,
                    apply_flux_corr=True,
                    match_flux='spectrum',
                    normalize_cont=False,
                    auto_limits=True
                ),
            },
            'plot_coadd': None,
            'plot_coadd_spec': {
                # Default plots of Coadd results
                'pfsGA-coadd-best-full-{id}': dict(
                    plot_flux=True,
                    plot_flux_model=True,
                    plot_mask=True,
                    apply_flux_corr=False,
                    normalize_cont=False,
                    auto_limits=True
                ),
                'pfsGA-coadd-residuals-{id}': dict(
                    plot_flux=False,
                    plot_flux_model=False,
                    plot_mask=True,
                    plot_flux_residual=True,
                    apply_flux_corr=False,
                    normalize_cont=False,
                    auto_limits=True
                ),
            },
            'plot_merged': None,
            'plot_merged_spec': {
                # Default plots of Merged results
                'pfsGA-merged-best-full-{id}': dict(
                    plot_flux=True,
                    plot_flux_model=True,
                    plot_mask=True,
                    apply_flux_corr=False,
                    normalize_cont=False,
                    auto_limits=True
                ),
                'pfsGA-merged-residuals-{id}': dict(
                    plot_flux=False,
                    plot_flux_model=False,
                    plot_mask=True,
                    plot_flux_residual=True,
                    apply_flux_corr=False,
                    normalize_cont=False,
                    auto_limits=True
                ),
            },
            **self.trace_args
        }

    def enumerate_visits(self):
        """
        Enumerate the visits in the configs and return an identity for each.
        """

        for i, visit in enumerate(sorted(self.target.observations.visit)):
            identity = SimpleNamespace(**self.target.get_identity(visit))
            observation = SimpleNamespace(**self.target.get_observation(visit))
            yield i, visit, identity, observation