from pfs.ga.common.config import Config

class ResamplingConfig(Config):
    """
    Configuration class for the resampling in the coadd step of the pipeline.
    
    Parameters
    ----------
    wave: list of float
        Wavelength interval for resampling.
    binning: str
        Binning type ('lin' or 'log').
    binsize: float
        Size of the bins for resampling.
    resolution: float
        Pixel sampling as wavelength / pixel size.
    resampler: str
        Resampling algorithm to use.
    """
    def __init__(
        self,
        wave = None,
        binning = 'lin',
        binsize = 0.5,
        resolution = None,
        resampler = 'fluxcons',
    ):

        self.wave = wave
        self.binning = binning
        self.binsize = binsize
        self.resolution = resolution
        self.resampler = resampler

        super().__init__()