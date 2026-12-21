import numpy as np

from pfs.ga.pfsspec.survey.pfs.utils import *

class CoaddStepMixin():
    pass

    # TODO: this is used in coadd as well as in chemfit steps
    #       find a suitable location for it
    # def _merge_spectra(self, context, coadd_spectra, no_data_bit, exclude_bits):
    #     # Merge the single arm spectra into a single spectrum
    #     # TODO: Now we assume that there is no overlap between the arms
    #     #       If we want to process observations with overlapping arms, we need to modify this
    #     merger = self._init_merger(context, no_data_bit, exclude_bits)
    #     merged_spectrum = merger.merge(coadd_spectra)

    #     # TODO: sky? covar? covar2? - these are required for a valid PfsFiberArray
    #     # TODO: these should go into the stacker class
    #     merged_spectrum.sky = np.zeros(merged_spectrum.wave.shape)
    #     merged_spectrum.covar = np.zeros((3,) + merged_spectrum.wave.shape)
    #     merged_spectrum.covar[1, :] = merged_spectrum.flux_err**2
    #     merged_spectrum.covar2 = np.zeros((1, 1), dtype=np.float32)

    #     context.state.coadd_stackers

    #     return merged_spectrum

    # def _append_metadata(self, context, coadd_spectra, merged_spectrum, mask_flags):
               
    #     # Append observation metadata, this is PFS-specific
    #     all_observations = []
    #     target = None
    #     for arm in context.state.tempfit_spectra:
    #         observations = []
    #         for s in context.state.tempfit_spectra[arm]:
    #             if s is not None:
    #                 observations.append(s.observations)
    #                 all_observations.append(s.observations)
    #                 if target is None:
    #                     target = s.target

    #         if arm in coadd_spectra:
    #             for s in coadd_spectra[arm]:
    #                 if s is not None:
    #                     s.observations = merge_observations(observations)
    #                     append_target(s, target)

    #     merged_spectrum.observations = merge_observations(all_observations)
    #     append_target(merged_spectrum, target)