import os
from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace

from pfs.ga.pfsspec.survey.pfs.datamodel import *

from pfs.ga.common.util.astro import *
from pfs.ga.common.scripts import Script
from pfs.ga.pfsspec.survey.repo import Repo, FileSystemRepo
from pfs.ga.pfsspec.survey.pfs import PfsStellarSpectrum
from pfs.ga.pfsspec.survey.pfs.io import PfsSpectrumReader
from pfs.ga.pfsspec.survey.pfs.utils import merge_observations
from pfs.ga.pfsspec.stellar.tempfit import TempFitFlag

from ..constants import Constants
from ..util import Timer
from ..common import Pipeline, PipelineStepResults, PipelineError
from ..repo import GAPipeWorkdirConfig
from .config import GAPipelineConfig
from .gapipelinecontext import GAPipelineContext
from .gapipelinestate import GAPipelineState
from .gapipelinetrace import GAPipelineTrace
from .steps import *

from ..setup_logger import logger

class GAPipeline(Pipeline):
    """
    Implements the Galactic Archeology Spectrum Processing Pipeline.

    Inputs are the `PfsSingle` files of all individual exposures belonging to the same
    `objId` as a dictionary indexed by `visit`. If the inputs are not provided on initialization,
    the files will be loaded based on the configuration object.

    The pipeline processes all exposures of a single object at a time and produces a
    PfsStar file which contains the measured parameters, their errors and full covariance
    matrix as well as a co-added spectrum, a continuum-normalized co-added spectrum and a
    best fit continuum model.

    The three main steps of the pipeline are i) line-of-sight velocity estimation,
    ii) abundance estimation and iii) spectrum stacking.
    """

    def __init__(self, /,
                 script: Script = None,
                 config: GAPipelineConfig = None,
                 config_repo: Repo = None,
                 input_repo: Repo = None,
                 work_repo: FileSystemRepo = None,
                 output_repo: FileSystemRepo = None,
                 trace: GAPipelineTrace = None,
                 id: str = None):
        """
        Initializes a GA Pipeline object for processing of individual exposures of a
        single object.

        Parameters
        ----------
        script: :obj:`Script`
            Script object for logging and command-line arguments
        config: :obj:`GAPipelineConfig`
            Configuration of the GA pipeline
        connector: :obj:`FileSystemRepo`
        trace: :obj:`GAPipelineTrace`
            Trace object for logging and plotting
        """

        # TODO: id and trace should be moved to the state object entirely
        # TODO: also move everything config related because that cannot be set on
        #       the pipeline level if the pipeline is stateless
        
        super().__init__(script=script, config=config, trace=trace)

        self.__id = id                          # Identity represented as string
        self.__config_repo = config_repo
        self.__input_repo = input_repo          #### multi-repo
        self.__work_repo = work_repo
        self.__output_repo = output_repo
       
    def reset(self):
        super().reset()

        # TODO: these all should go to the state or context object

        # TODO: keep this cache around instead when processing multiple objects
        self.product_cache = None           

        # Pipeline state variables

        self.required_product_types = None

        self.output_product_type = PfsStar
        self.output_product = None

        self.snr = None                       # SNR calculator class for each arm

        self.tempfit = None                   # TempFit object
        self.tempfit_arms = None              # Arms used for RV fitting
        self.tempfit_spectra = None           # Spectra used for RV fitting
        self.tempfit_observations = None      # Observations of all spectra loaded for RV fitting, including those left out
        self.tempfit_grids = None             # Template grids for RV fitting
        self.tempfit_psfs = None              # PSFs for RV fitting
        self.tempfit_photometry_flags = None  # Flags indicating missing photometry
        self.tempfit_results = None           # Results from TempFit

    def update(self, script=None, config=None, repo=None, trace=None, id=None):
        super().update(script=script, config=config, trace=trace)

        # TODO: id and trace should be moved to the state object entirely
        # TODO: also move everything config related because that cannot be set on
        #       the pipeline level if the pipeline is stateless

        self.__input_repo = repo if repo is not None else self.__input_repo
        self.__id = id if id is not None else self.__id

        if self.trace is not None:
            self.trace.update(id=self.__id)

        # TODO: reset anything else?

    #region Properties

    def __get_id(self):
        return self.__id
    
    def __set_id(self, value):
        self.__id = value

    id = property(__get_id, __set_id)

    #endregion

    def create_context(self, state=None, trace=None):    
        context = GAPipelineContext(
            id = self.__id,
            pipeline = self,
            input_repo = self.__input_repo,
            work_repo = self.__work_repo,
            config = self.config,
            state = state,
            trace = trace
        )

        return context

    def create_state(self, pipeline=None, config=None):
        """
        Instantiate a state object that will be passed to each step of the pipeline.
        """

        # TODO: id and trace should be moved to the state object entirely
        # TODO: also move everything config related because that cannot be set on
        #       the pipeline level if the pipeline is stateless

        return GAPipelineState()
    
    def destroy_state(self, state):
        """Clean up the state object after the pipeline execution."""

        del state

    def create_steps(self):
        return [
            {
                'type': ValidateStep,
                'name': 'validate',
                'func': ValidateStep.run,
                'critical': True,
            },
            {
                'type': InitStep,
                'name': 'init',
                'func': InitStep.run,
                'critical': True,
            },
            {
                'type': LoadStep,
                'name': 'load',
                'func': LoadStep.run,
                'critical': True,
                'substeps': [
                    {
                        'name': 'load_validate',
                        'func': LoadStep.validate,
                        'critical': True
                    }
                ]
            },
            {
                'type': TempFitStep,
                'name': 'tempfit',
                'func': TempFitStep.init,
                'critical': True,
                'substeps': [
                    {
                        'name': 'tempfit_load',
                        'func': TempFitStep.load,
                        'critical': True,
                        'substeps': [
                            {
                                'name': 'tempfit_load_validate',
                                'func': TempFitStep.validate_data,
                                'critical': True
                            }
                        ]
                    },
                    {
                        'name': 'tempfit_preprocess',
                        'func': TempFitStep.preprocess,
                        'critical': True,
                    },
                    {
                        'name': 'tempfit_guess',
                        'func': TempFitStep.guess,
                        'critical': True,
                    },
                    {
                        'name': 'tempfit_run',
                        'func': TempFitStep.run,
                        'critical': True,
                    },
                    {
                        'name': 'tempfit_error',
                        'func': TempFitStep.calculate_error,
                        'critical': True,
                    },
                    {
                        'name': 'tempfit_finish',
                        'func': TempFitStep.finish,
                        'critical': True,
                    },
                    {
                        'name': 'tempfit_map_log_L',
                        'func': TempFitStep.map_log_L,
                        'critical': False,
                    },
                    {
                        'name': 'tempfit_cleanup',
                        'func': TempFitStep.cleanup,
                        'critical': True,
                    },
                ]
            },
            {
                'type': CoaddStep,
                'name': 'coadd',
                'func': CoaddStep.init,
                'critical': True,
                'substeps': [
                    {
                        'name': 'coadd_run',
                        'func': CoaddStep.run,
                        'critical': True,
                    },
                    {
                        'name': 'coadd_finish',
                        'func': CoaddStep.finish,
                        'critical': True,
                    },
                    {
                        'name': 'coadd_cleanup',
                        'func': CoaddStep.cleanup,
                        'critical': True,
                    },
                ]
            },
            {
                'type': ChemFitStep,
                'name': 'chemfit',
                'func': ChemFitStep.init,
                'critical': True,
                'substeps': [
                    {
                        'name': 'chemfit_run',
                        'func': ChemFitStep.run,
                        'critical': True,
                    },
                    {
                        'name': 'chemfit_cleanup',
                        'func': ChemFitStep.cleanup,
                        'critical': True,
                    },
                ]
            },
            {
                'type': SaveStep,
                'name': 'save',
                'func': SaveStep.run,
                'critical': False
            },
            {
                'type': CleanupStep,
                'name': 'cleanup',
                'func': CleanupStep.run,
                'critical': False
            },
        ]
    
    def get_product_workdir(self):
        return self.__work_repo.format_dir(
            GAPipelineConfig,
            self.config.target.identity,
            variables={ 'workdir': self.config.workdir }
        )

    def get_product_outdir(self):
        return self.__output_repo.format_dir(
            PfsStar,
            self.config.target.identity,
            variables={ 'datadir': self.config.outdir }
        )

    def get_loglevel(self):
        return self.config.loglevel
    
    def get_product_logdir(self):
        """
        Return the directory were the log belonging to the product of this
        pipeline will be stored.
        """

        dir = self.get_product_workdir()
        if self.config.logdir is not None:
            return os.path.join(dir, self.config.logdir)
        else:
            return dir

    def get_product_logfile(self):
        """
        Return the full path to the logfile for the currently processed product.
        """

        dir = self.get_product_workdir()
        filename = self.__work_repo.format_filename(GAPipelineConfig, self.config.target.identity)
        filename, _ = os.path.splitext(filename)
        if self.config.logdir is not None:
            return os.path.join(dir, self.config.logdir, filename + '.log')
        else:
            return os.path.join(dir, filename + '.log')
        
    def get_product_figdir(self):
        """
        Return the directory were the figures belonging to the product of this
        pipeline will be stored.
        """

        dir = self.get_product_workdir()
        if self.config.figdir is not None:
            return os.path.join(dir, self.config.figdir)
        else:
            return dir

    def get_figure_archive_filename(self):
        """
        Return the name of the zip file that stores the figures belonging to the
        product of this pipeline. It follows the name of the log file.
        """

        filename, _ = os.path.splitext(os.path.basename(self.get_product_logfile()))
        return filename + '_figures.zip'
    
    def _get_log_message_step_start(self, name):
        return f'Executing GA pipeline step `{name}` for {self.__id}'

    def _get_log_message_step_stop(self, name):
        return f'GA pipeline step `{name}` for {self.__id} completed successfully in {{elapsed_time:.3f}} seconds.'

    def _get_log_message_step_error(self, name, ex):
        return f'GA pipeline step `{name}` for {self.__id} failed with error `{type(ex).__name__}`.'

    def _save_exceptions(self, exceptions, tracebacks):
        """
        Write the exceptions and the stack traces to a file.
        """

        if exceptions is not None and len(exceptions) > 0:
            # Get full path of log file without extension
            logfile = self.get_product_logfile()
            if logfile is not None:
                logdir = os.path.dirname(logfile)
                logfile = os.path.basename(logfile)
                logfile = os.path.splitext(logfile)[0]
                fn = os.path.join(logdir, logfile + '.traceback')
                with open(fn, 'a') as f:
                    for i in range(len(exceptions)):
                        f.write(repr(exceptions[i]))
                        f.write('\n')
                        f.writelines(tracebacks[i])
                        f.write('\n')

    def __get_product_cache_keys(self, product_type, identity):
        if isinstance(product_type, tuple) and issubclass(product_type[-1], PfsFiberArray):
            # e.g. PfsSingle within PfsCalibrated
            return product_type[-1], identity.visit, identity.objId
        elif issubclass(product_type, PfsFiberArray):
            # Data product contains a single object
            return product_type, identity.visit, identity.objId
        elif product_type is PfsArm:
            # Specialcase of PfsArm which is by arm and by spectrograph
            if hasattr(identity, 'arm') and hasattr(identity, 'spectrograph'):
                return product_type, identity.visit, (identity.arm, identity.spectrograph)
            else:
                return product_type, identity.visit, None
        elif issubclass(product_type, PfsFiberArraySet):
            # Data product contains multiple objects
            return product_type, identity.visit, None
        elif issubclass(product_type, PfsDesign):
            return product_type, identity.visit, None
        else:
            raise NotImplementedError('Product type not recognized.')

    def __is_in_product_cache(self, product_type, identity):
        """
        Check if the product is already in the cache. If so, return it, otherwise return None.
        """

        product_type, visit, key = self.__get_product_cache_keys(product_type, identity)

        if self.product_cache is None or visit not in self.product_cache.get(product_type, {}):
            return False

        # Products with multiple objects are stored directly under the visit, without a key
        return key is None or key in self.product_cache[product_type][visit]

    def add_product_to_cache(self, product, identity, data):
        pr, v, k = self.__get_product_cache_keys(product, identity)

        if pr not in self.product_cache:
            self.product_cache[pr] = {}

        if k is None:
            self.product_cache[pr][v] = data
        else:
            if v not in self.product_cache[pr]:
                self.product_cache[pr][v] = {}
            self.product_cache[pr][v][k] = data

    def get_product_from_cache(self, product, identity):
        pr, v, k = self.__get_product_cache_keys(product, identity)

        if k is None:
            return self.product_cache[pr][v]
        else:
            return self.product_cache[pr][v][k]

    def locate_data_products(self, product_type, arms=None, required=True):
        """
        Try to look up each data product, first in the product cache, then
        in the data repositories. If `required` is `True`, raise an error if the
        product is not found in any of the repositories.
        """

        # TODO: consider merging this function with ConfigureScript.__locate_required_products

        product_name = ','.join([p.__name__ for p in product_type]) if isinstance(product_type, tuple) else product_type.__name__

        for i, visit, identity, observation in self.config.enumerate_visits():

            # Iterate over the arms if loading a product that stores spectra by arm
            if arms is not None:
                ids = []
                for arm in arms:
                    if arm in observation.arms:
                        id = deepcopy(identity)
                        id.arm = arm
                        id.spectrograph = observation.spectrograph
                        ids.append(id)
            else:
                ids = [ deepcopy(identity) ]

            # No product to locate
            if len(ids) == 0:
                continue

            # Try to look up the product in the cache first
            all_found = True
            for id in ids:
                if self.__is_in_product_cache(product_type, id):
                    pass
                else:
                    all_found = False
                    break

            if all_found:
                logger.debug(f'Product `{product_name}` for identity `{id}` found in cache.')
                return
            else:
                logger.debug(f'Product `{product_name}` for identity `{id}` not found in cache, looking up in repositories.')

            # Product not found in cache of cache is empty, look up the file location using
            # the input repository with fall-back to the work repository, in case some of the
            # data products are already copied to the output directory.
            found = False
            for repo in [self.__config_repo, self.__input_repo, self.__work_repo]:
                if not repo.has_product(product_type):
                    logger.debug(f'Product type `{product_name}` not available in repository of type {type(repo).__name__}.')
                    continue

                all_found = True
                for id in ids:
                    try:
                        repo.locate_product(product_type, **id.__dict__)
                        logger.debug(f'Product type `{product_name}` found in repository of type {type(repo).__name__}.')
                        continue
                    except KeyError:
                        # The product type is not available in the repository, skip
                        all_found = False
                        logger.debug(f'Product type `{product_name}` not available in repository of type {type(repo).__name__}.')
                        break
                    except FileNotFoundError:
                        # The product file is not available in the repository, skip
                        all_found = False
                        logger.debug(f'{product_name} file for identity `{id}` not available in repository of type {type(repo).__name__}.')
                        break

                if not all_found:
                    continue
                else:
                    found = True
                    break

            if not found:
                msg = f'{product_name} file for identity `{id}` not available.'
                if required:
                    raise PipelineError(msg)
                else:
                    logger.warning(msg)

    def load_input_products(self, product, arms=None):
        """
        Load the source data product for each visit, if it's not already available.

        The identities of the products are read from the config.

        Parameters
        ----------
        product: :obj:`type`
            Type of the product to load
        cache: :obj:`dict`
            Cache of the loaded products
        """

        if self.product_cache is None:
            self.product_cache = {}

        if isinstance(product, tuple) and product[-1] not in self.product_cache:
            self.product_cache[product[-1]] = {}
        elif product not in self.product_cache:
            self.product_cache[product] = {}

        product_name = ','.join([p.__name__ for p in product]) if isinstance(product, tuple) else product.__name__

        q = 0
        for i, visit, identity, observation in self.config.enumerate_visits():
            
            # Iterate over the arms if loading a product that stores spectra by arm
            if arms is not None:
                ids = []
                for arm in arms:
                    if arm in observation.arms:
                        id = deepcopy(identity)
                        id.arm = arm
                        id.spectrograph = observation.spectrograph
                        ids.append(id)
            else:
                ids = [ deepcopy(identity) ]

            # No product to load
            if len(ids) == 0:
                continue
            
            if isinstance(product, tuple) and issubclass(product[-1], PfsFiberArray):
                # e.g. PfsSingle within PfsCalibrated
                if not self.__is_in_product_cache(product, identity):
                    found = False
                    for repo in [self.__input_repo, self.__work_repo]:
                        try:
                            # Contents are returned as a generator, so we need to iterate over it
                            # but we expect only one item to be returned
                            results = repo.load_products_from_container(*product, identity=identity)
                            for data, id, filename in results:
                                break
                            data.filename = filename
                            self.add_product_to_cache(product, identity, data)
                            found = True
                            q += 1
                        except KeyError:
                            # The product type is not available in the repository, skip
                            continue

                    if not found:
                        msg = f'{product} file for identity `{identity}` not available.'
                        raise FileNotFoundError(msg)
            elif issubclass(product, PfsFiberArray):
                # Data product containing a single object                
                if not self.__is_in_product_cache(product, identity):
                    found = False
                    for repo in [self.__input_repo, self.__work_repo]:
                        if not repo.has_product(product):
                            continue

                        try:
                            data, id, filename = repo.load_product(product, identity=identity)
                            data.filename = filename
                            self.add_product_to_cache(product, identity, data)
                            found = True
                            q += 1
                            break
                        except FileNotFoundError:
                            # The product file is not available in the repository, skip
                            continue
                        except KeyError:
                            # The product type is not available in the repository, skip
                            continue

                    if not found:
                        msg = f'{product_name} file for identity `{identity}` not available.'
                        raise FileNotFoundError(msg)
            elif issubclass(product, (PfsFiberArraySet, PfsTargetSpectra, PfsConfig)):
                # Data product containing multiple objects
                if not all(self.__is_in_product_cache(product, id) for id in ids):
                    found = False
                    for repo in [self.__config_repo, self.__input_repo, self.__work_repo]:
                        if not repo.has_product(product):
                            continue

                        all_found = True
                        for id in ids:
                            # The same file can contain all arms, only load it once
                            if self.__is_in_product_cache(product, id):
                                continue

                            try:
                                data, _, filename = repo.load_product(product, identity=id)
                                self.add_product_to_cache(product, id, data)
                                q += 1
                            except FileNotFoundError:
                                # The product file is not available in the repository, skip
                                all_found = False
                                continue
                            except KeyError:
                                # The product type is not available in the repository, skip
                                all_found = False
                                continue

                        if not all_found:
                            continue
                        else:
                            found = True
                            break

                    if not found:
                        msg = f'{product_name} file for identity `{identity}` not available.'
                        raise FileNotFoundError(msg)
            else:
                raise NotImplementedError('Product type not recognized.')
               
        logger.info(f'A total of {q} {product_name} data files loaded successfully for {self.__id}.')

    def validate_input_products(self, product, arms=None):

        target = None

        for i, visit, identity, observation in self.config.enumerate_visits():

            # Iterate over the arms if loading a product that stores spectra by arm
            if arms is not None:
                ids = []
                for arm in arms:
                    if arm in observation.arms:
                        id = deepcopy(identity)
                        id.arm = arm
                        id.spectrograph = observation.spectrograph
                        ids.append(id)
            else:
                ids = [ deepcopy(identity) ]

            for id in ids:
                data = self.get_product_from_cache(product, id)
                
                # Expand if it is a container type
                if isinstance(product, tuple):
                    product = product[-1]
                
                if issubclass(product, PfsFiberArray):
                    # Make sure that targets are the same
                    if target is None:
                        target = data.target
                    elif target.catId != data.target.catId or target.objId != data.target.objId:
                        raise PipelineError(f'Target information in PfsSingle files do not match.')
                elif issubclass(product, PfsFiberArraySet):
                    pass
                elif issubclass(product, PfsTargetSpectra):
                    pass
                elif issubclass(product, PfsDesign):
                    pass
                else:
                    raise NotImplementedError('Product type not recognized.')

                self.validate_input_product(product, visit, data)

        # TODO: Count spectra per arm and write report to log

    def validate_input_product(self, product, visit, data):       
        identity = self.get_product_identity(data)

        # Expand if it is a container type
        if isinstance(product, tuple):
            product = product[-1]

        if issubclass(product, PfsFiberArray):
            # Verify that it is a single visit and not a co-add
            if data.nVisit != 1:
                raise PipelineError(f'More than one visit found in `{product.__name__}` for `{identity}`.')
            
            # Verify that visit numbers match
            if visit not in data.observations.visit:
                raise PipelineError(f'Visit does not match visit ID found in `{product.__name__}` for `{identity}`.')
            
            if data.target.catId != self.config.target.identity.catId:
                raise PipelineError(f'catId in config `{self.config.target.catId}` does not match catID in `{product.__name__}` for `{identity}`.')

            if data.target.objId != self.config.target.identity.objId:
                raise PipelineError(f'objId in config `{self.config.target.objId}` does not match objID in `{product.__name__}` for `{identity}`.')
        elif issubclass(product, PfsFiberArraySet):
            if visit != data.identity.visit:
                raise PipelineError(f'Visit does not match visit ID found in `{product.__name__}` for `{identity}`.')
        elif issubclass(product, PfsTargetSpectra):
            # Verify that visit numbers match
            if visit != data[list(data.keys())[0]].observations.visit[0]:
                raise PipelineError(f'Visit does not match visit ID found in `{product.__name__}` for `{identity}`.')
        elif issubclass(product, PfsDesign):
            if issubclass(product, PfsConfig):
                # Verify that visit numbers match
                if visit != data.visit:
                    raise PipelineError(f'Visit does not match visit ID found in `{product.__name__}` for `{identity}`.')
                
            if self.config.target.identity.catId not in data.catId:
                raise PipelineError(f'catId in config `{self.config.target.identity.catId}` does not match catID in `{product.__name__}` for `{identity}`.')
            
            if self.config.target.identity.objId not in data.objId:
                raise PipelineError(f'objId in config `{self.config.target.identity.objId}` does not match objID in `{product.__name__}` for `{identity}`.')
        else:
            raise NotImplementedError('Product type not recognized.')
        
        # TODO: compare flags and throw a warning if bits are not the same in every file

        # TODO: write log message

    def get_product_identity(self, data):
        found = False
        for repo in [self.__input_repo, self.__work_repo]:
            try:
                return repo.get_identity(data)
            except KeyError:
                # The product type is not available in the repository, skip
                continue

        raise NotImplementedError()

    def unload_data_products(self):
        # TODO: implement clean-up logic for batch processing mode
        raise NotImplementedError()
    
    def save_output_product(self, product, identity=None, create_dir=True, exist_ok=True):
        """
        Save the output product to the output directory.
        """

        for repo in [self.__work_repo, self.__output_repo]:
            if repo.has_product(type(product)):
                identity, filename = repo.save_product(
                    product,
                    identity = identity,
                    variables = {
                        'datadir': self.config.outdir,
                    },
                    create_dir = create_dir,
                    exist_ok = exist_ok)

                logger.info(f'Output file saved to `{filename}`.')        
                return identity, filename

        raise PipelineError('No repository available for saving the output product.')
    
    def get_avail_arms(self, product):
        """
        Return a set of arms that are available in the observations.
        """

        avail_arms = set()

        for i, visit, identity, observation in self.config.enumerate_visits():
            data = self.get_product_from_cache(product, identity)

            if issubclass(product, PfsFiberArray):
                arms = data.observations.arm[0]
            elif product is PfsArm:
                # In this specal case, the data is a dict indexed by (arm, spectrograph)
                arms = ''.join([ a for a, _ in data ])
            elif issubclass(product, PfsFiberArraySet):
                arms = data.identity.arm
            elif issubclass(product, PfsTargetSpectra):
                arms = data[list(data.keys())[0]].observations.arm[0]
            else:
                arms = ''
                    
            avail_arms = avail_arms.union([ a for a in arms ])

        # TODO: add option to require that all observations contain all arms

        # TODO: we actually know what arms are available from the config

        return avail_arms
    
    def __read_spectrum(self, products, reader, visit, arm, identity, wave_limits):
        
        # To read everything about a spectrum we usually need the corresponding PfsConfig file
        
        spec = PfsStellarSpectrum()
        found = False

        # Make sure PfsConfig is read first if it's in the list of products because
        # other products might need information from it
        # Cannot read a spectrum from a config file but can update its metadata
        for t in products:
            # If it is a container type, use the last element
            if isinstance(t, tuple):
                t = t[-1]

            if issubclass(t, PfsConfig):
                data = self.get_product_from_cache(t, identity)
                if reader.is_available(data, arm=arm, objid=identity.objId):
                    reader.read_from_pfsConfig(data, spec, arm=arm, objid=identity.objId)
                else:
                    return False, None
        
        for t in products:
            data = self.get_product_from_cache(t, identity)
            
            # If it is a container type, use the last element
            if isinstance(t, tuple):
                t = t[-1]
                
            if issubclass(t, PfsFiberArray):            # PfsSingle etc
                if reader.is_available(data, arm=arm):
                    reader.read_from_pfsFiberArray(data, spec, arm=arm, wave_limits=wave_limits)
                    found = True
                else:
                    return False, None
            elif issubclass(t, PfsFiberArraySet):       # PfsMerged, PfsArm, etc
                if reader.is_available(data, arm=arm):
                    reader.read_from_pfsFiberArraySet(data, spec, arm=arm,
                                                      fiberid=spec.fiberid,
                                                      wave_limits=wave_limits)
                    found = True
                else:
                    return False, None
            elif issubclass(t, PfsTargetSpectra):       # PfsCalibrated etc
                if reader.is_available(data, arm=arm, objid=identity.objId):
                    reader.read_from_pfsTargetSpectra(data, spec, arm=arm,
                                                      objid=identity.objId,
                                                      wave_limits=wave_limits)
                    found = True
                else:
                    return False, None
            elif issubclass(t, PfsConfig):
                pass
            else:
                raise NotImplementedError('Product type not recognized.')

        # TODO: add other parameters from the config file such as megnitude etc.
            
        return found, spec
    
    def read_spectra(self, products, arms):
        # Extract spectra from the input products for each visit in a format
        # required by pfsspec. Also return observation metadata which will be
        # required for the final output data product PfsStar.

        reader = PfsSpectrumReader()

        read_count = 0
        skipped_count = 0

        spectra = { arm: {} for arm in arms }

        for i, visit, identity, observation in self.config.enumerate_visits():
            for arm in arms:
                wave_limits = self.config.arms[arm]['wave']
                id = deepcopy(identity)
                id.arm = arm
                id.spectrograph = observation.spectrograph
                found, spec = self.__read_spectrum(products, reader, visit, arm, id, wave_limits)

                if found:
                    spectra[arm][visit] = spec
                    read_count += 1
                else:
                    spectra[arm][visit] = None
                    skipped_count += 1

        logger.info(f'Extracted {read_count} and skipped {skipped_count} spectra.')

        return spectra

    #region Masks

    def get_mask_bits(self, spectra, mask_flags, arm=None):
        """
        Get the mask bits matching the flags. Assume all spectra define the same
        bits so return them from the very first spectrum.

        Parameters:
        -----------
        spectra : dict of list
            Spectra grouped by arm.
        mask_flags : list or list of list
            Mask flags to match.
        arm : str, optional
            Arm to get the mask bits from. If None, use the first arm.

        Returns:
        --------
        dict
            Mask bits matching the flags.
        """

        # Figure out if mask_flags is a single list or list of lists
        if mask_flags is None:
            return None

        for a in [ arm ] if arm is not None else spectra:
            for s in spectra[a]:
                if s is not None:
                    return s.get_mask_bits(mask_flags)
        
        return None

    #endregion
    #region Spectrum metadata

    def collect_spectra_metadata(self, spectra):
        """
        Collect observation metadata from the spectra for each arm.
        """

        observations = { arm: [] for arm in spectra }
        target = None
        mask_flags = None
        for arm in spectra:
            for s in spectra[arm]:
                if s is not None:
                    observations[arm].append(s.observations)
                    if target is None:
                        target = s.target
                    if mask_flags is None:
                        mask_flags = s.mask_flags

            observations[arm] = merge_observations(observations[arm])

        return target, observations, mask_flags

    def append_spectrum_metadata(
        self,
        spectrum,
        target=None,
        observations=None,
        mask_flags=None
    ):

        if target is not None:
            spectrum.target = target
            spectrum.catid = target.catId
            spectrum.id = target.objId

        if observations is not None:
            spectrum.observations = observations

        if mask_flags is not None:
            spectrum.mask_flags = mask_flags

    def append_spectra_metadata(
        self,
        spectra,
        target=None,
        observations=None,
        mask_flags=None
    ):
        """
        Append metadata to spectra.

        Parameters:
        -----------
        spectra : dict
            Spectra grouped by arm.
        target : optional
            Target metadata to append to each spectrum.
        observations : dict, optional
            Observation metadata keyed by arm.
        mask_flags : optional
            Mask flags to append to each spectrum.
        """

        for arm in spectra:
            for s in spectra[arm]:
                if s is not None:
                    self.append_spectrum_metadata(
                        s,
                        target=target,
                        observations=observations[arm],
                        mask_flags=mask_flags
                    )

    def append_spectrum_params(self, spectrum, tempfit_results):
        """
        Append the best fit RV and template parameters, and the flags of the fit to the spectrum. In
        addition to the parameters used by the model grid, the ones calculated from them are also included.
        """

        spectrum.params_fit = {
            **tempfit_results.params_fit,
            **tempfit_results.params_conv,
            'v_los': tempfit_results.rv_fit
        }

        # Parameters with a fixed value have no error
        spectrum.params_err = {
            **{ p: tempfit_results.params_err[p] for p in tempfit_results.params_free },
            **{ p: err for p, err in tempfit_results.params_conv_err.items() if err != 0 },
            'v_los': tempfit_results.rv_err
        }

        spectrum.fit_flags = TempFitFlag.get_names(tempfit_results.flags)
        params_flags = {
            **tempfit_results.params_flags,
            **tempfit_results.params_conv_flags,
            'v_los': tempfit_results.rv_flags
        }
        spectrum.params_flags = { p: TempFitFlag.get_names(f) for p, f in params_flags.items() }

    def append_spectra_params(self, spectra, tempfit_results):
        """
        Append the best fit RV and template parameters, and the flags of the fit to each spectrum.
        """

        for arm in spectra:
            for s in spectra[arm]:
                if s is not None:
                    self.append_spectrum_params(s, tempfit_results)

    def update_spectra_metadata(self, spectra, observations):
        # Update metadata from the config, which is generated based on the obs log
        count = 0
        for i, visit in enumerate(observations.visit):
            for arm in spectra:
                if visit in spectra[arm] and spectra[arm][visit] is not None:
                    # Assume spectrum is a single exposure
                    spec = spectra[arm][visit]

                    # pfsspec attributes
                    if observations is not None:
                        if observations.obsTime is not None:
                            spec.obs_time = datetime.fromisoformat(observations.obsTime[i])
                        if observations.expTime is not None:
                            spec.exp_time = observations.expTime[i]
                        if observations.seeing is not None:
                            spec.seeing = observations.seeing[i]

                        # Only available from PfsConfig, use the value from the config file for
                        # products that are read without it
                        if spec.fiber_status is None and observations.fiberStatus is not None:
                            spec.fiber_status = FiberStatus(observations.fiberStatus[i])

                        # datamodel attributes
                        if observations.obsTime is not None:
                            spec.observations.obsTime = [ observations.obsTime[i] ]
                        if observations.expTime is not None:
                            spec.observations.expTime = [ observations.expTime[i] ]

                        # TODO: these cannot be set directly
                        # spec.identity.obsTime = spec.obs_time
                        # spec.identity.expTime = spec.exp_time

                    count += 1

        if count > 0:
            logger.info(f'Updated metadata for {count} spectra based on the configuration file.')

        return spectra

    def add_spectrum_extra_mask_flags(self, spectrum, flags):
        spectrum.mask_flags.update(flags)

    def add_spectra_extra_mask_flags(self, spectra, flags):
        """
        Define additional flags for the spectra. These will be saved in the final data product
        """
        for arm in spectra:
            for s in spectra[arm]:
                if s is not None:
                    self.add_spectrum_extra_mask_flags(s, flags)

    #endregion

    def calculate_snr(self, spectra, arms, snr):
        """
        Calculate the signal to noise ratio for each spectrum in each arm.

        Parameters
        ----------
        spectra: :obj:`dict`
            Dictionary of spectra indexed by arm and visit
        arms: :obj:`dict`
            Dictionary of arm configurations
        snr: :obj:`dict`
            Dictionary of SNR calculator objects indexed by arm
        """

        count = 0
        mean_snr = 0.0

         # Calculate the signal to noise for each exposure
        for arm in spectra:
            for visit, spec in spectra[arm].items():
                mask_bits = spec.get_mask_bits(arms[arm]['snr']['mask_flags'])
                spec.calculate_snr(snr[arm], mask_bits=mask_bits)

                count += 1
                mean_snr += spec.snr

        if count > 0:
            logger.info(f'Calculated SNR for {count} spectra with mean SNR={mean_snr/count:.2f}.')

    #region Wavelength conversion utilities

    def normalize_wave_intervals(self, intervals, frame='both', rv=None):
        """
        Extract wavelength intervals used for masking spectra. Wavelengths are
        returned in observed frame, so rest wavelengths are converted to observed
        frame using the provided Doppler shift.
                
        Parameters
        ----------
        intervals : None, list of lists, or dict
            - None: return None
            - list of lists: return as-is (treated as observed-frame)
            - dict with 'obs' and/or 'rest' keys: extract based on frame parameter
        frame : str, optional
            Which intervals to extract:
            - 'obs': observed-frame intervals only
            - 'rest': rest-frame intervals only
            - 'both': merge obs and rest intervals (default)
        rv : float, optional
            Radial velocity (in km/s) to apply when converting rest-frame intervals to
            observed frame. Only used if frame='rest' or frame='both' and rest intervals
            are present.
        
        Returns
        -------
        None or list of lists
            Intervals in requested frame(s), or None if none available
        """
        if intervals is None:
            return None
        
        if isinstance(intervals, dict):
            if frame == 'obs':
                return intervals.get('obs', None)
            elif frame == 'rest':
                return self.__convert_wave_intervals_to_obs_frame(intervals.get('rest', None), rv)
            elif frame == 'both':
                obs = intervals.get('obs', None)
                rest = self.__convert_wave_intervals_to_obs_frame(intervals.get('rest', None), rv)
                return self.__merge_wave_intervals(obs, rest)
            else:
                raise ValueError(f"frame must be 'obs', 'rest', or 'both', got '{frame}'")
        else:
            # list of lists is treated as observed-frame
            if frame == 'obs':
                return intervals
            elif frame == 'rest':
                return None
            elif frame == 'both':
                return intervals
            else:
                raise ValueError(f"frame must be 'obs', 'rest', or 'both', got '{frame}'")

    def __convert_wave_intervals_to_obs_frame(self, intervals, rv):
        """
        Convert rest-frame wavelength intervals to observed frame.
                
        Parameters
        ----------
        intervals : None, list of lists
            Wavelength intervals in the rest frame.
        rv : float
            Radial velocity in km/s (positive for recession)
        
        Returns
        -------
        None or list of lists
            Converted intervals in observed frame, or None if no rest-frame intervals exist
        """
        if intervals is None:
            return None
        else:
            # Doppler shift formula: lambda_obs = lambda_rest * (1 + v/c)
            # where v > 0 means recession
            z = rv_to_z(rv)
            
            rest_intervals = []
            for wmin, wmax in intervals:
                rest_intervals.append([wmin * (1.0 + z), wmax * (1.0 + z)])
            
            return rest_intervals

    def __merge_wave_intervals(self, *interval_lists):
        """
        Merge arbitrary number of interval lists.
        
        Parameters
        ----------
        *interval_lists : None or list of lists
            Arbitrary number of interval lists (None values are ignored)
        
        Returns
        -------
        None or list of lists
            Merged intervals, or None if all are None
        """
        merged = []
        for intervals in interval_lists:
            if intervals is not None:
                merged.extend(intervals)
        
        return merged if merged else None

    #endregion