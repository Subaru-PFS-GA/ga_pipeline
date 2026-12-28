from typing import Dict

from pfs.ga.common.config import Config

from .resamplingconfig import ResamplingConfig

class CoaddConfig(Config):
    """
    Configuration class for the coadd step of the pipeline.
    
    Parameters
    ----------
    coadd_arms: list of str
        List of arm names to calculate the coadded spectra for.
    stacker_args: dict
        Arguments for the stacker algorithm. See pfs.ga.pipeline.stack.Stacker for details.
    trace_args: dict
        Trace parameters for the coadd step.
    """
    def __init__(
        self,
        resampling: Dict[str, ResamplingConfig] = None,
    ):

        self.coadd_arms = [ 'b', 'm', 'n' ]

        # Additional flags to be defined on coadded spectrum.
        self.mask_flags_extra = {
            20: 'TEMPFIT_EXCLUDE',
            21: 'BAD_FLUXMODEL',
        }
        
        # Flags to exclude from coadding
        self.mask_flags_exclude = [ 
            'NO_DATA',
            'BAD',
            'SAT',
            'CR',
            'INTRP',
            'BAD_FLAT',
            'SUSPECT',
            'UNMASKEDNAN'
        ]
        
        # Flags to set on coadded spectrum
        self.mask_flag_no_data = 'NO_DATA'                  # No data in pixel for any of the exposures

        self.resampling = resampling if resampling is not None else {
            'b': ResamplingConfig(
                wave = [ 3700, 6610 ],
                binsize = 0.625
            ),
            'r': ResamplingConfig(
                wave = [ 6170, 9830 ],
                binsize = 0.8
            ),
            'm': ResamplingConfig(
                wave = [ 6980, 9000 ],
                binsize = 0.445
            ),
            'n': ResamplingConfig(
                wave = [ 9280, 12720 ],
                binsize = 0.755
            ),
        }

        self.stacker_args = {
            'normalize_cont': True,
            'apply_flux_corr': True,
        }

        self.trace_args = {
            'plot_level': 1,
            'plot_input': None,
            'plot_stack': None,
            'plot_merged': None,
        }

        super().__init__()