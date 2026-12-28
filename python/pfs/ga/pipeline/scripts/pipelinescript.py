import os
import argparse
from glob import glob
from types import SimpleNamespace
import numpy as np
import pandas as pd
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from dateutil import parser as dateparser
from collections import defaultdict
from astropy.coordinates import SkyCoord
import astropy.units as u

from pfs.ga.common.scripts import Script
from pfs.ga.common.config import ConfigJSONEncoder
from pfs.ga.pfsspec.core import Physics
from pfs.ga.pfsspec.core import Trace
from pfs.ga.pfsspec.survey.pfs.datamodel import *
from pfs.ga.pfsspec.survey.repo import FileSystemRepo, ButlerRepo
from pfs.ga.pfsspec.survey.pfs import PfsGen3Repo
from ..gapipe.config import *
from ..repo import (
    GAPipeWorkdirConfig, PfsGen3ButlerConfig, PfsGen3FileSystemConfig,
    PfsGAFileSystemConfig, PfsConfigOnlyConfig
)
from ..common import PipelineError

from ..setup_logger import logger

class PipelineScript(Script):
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.__repo_types = {
            'butler_repo': dict(
                repo_type = ButlerRepo,
                config = PfsGen3ButlerConfig
            ),
            'config_repo': dict(
                repo_type = FileSystemRepo,
                config = PfsConfigOnlyConfig
            ),
            'input_repo': dict(
                repo_type = FileSystemRepo,
                config = PfsGen3FileSystemConfig
            ),
            'work_repo': dict(
                repo_type = FileSystemRepo,
                config = GAPipeWorkdirConfig
            ),
            'output_repo': dict(
                repo_type = FileSystemRepo,
                config = PfsGAFileSystemConfig
            ),
        }

        self.__plot_level = None

        self.__config = self._create_config()
        self.__use_butler = None        # Use Butler for pfsConfig files and input files

        self.__config_repo = None       # Data repository to read PfsConfig files from
        self.__input_repo = None        # Data repository of input file
        self.__work_repo = None         # Working data repository for intermediate files
        self.__output_repo = None       # Data repository for output files

    def __get_plot_level(self):
        return self.__plot_level

    plot_level = property(__get_plot_level)

    def __get_use_butler(self):
        return self.__use_butler

    use_butler = property(__get_use_butler)

    def __get_config(self):
        return self.__config
    
    config = property(__get_config)

    def __get_config_repo(self):
        return self.__config_repo

    config_repo = property(__get_config_repo)

    def __get_input_repo(self):
        return self.__input_repo

    input_repo = property(__get_input_repo)

    def __get_work_repo(self):
        return self.__work_repo
    
    work_repo = property(__get_work_repo)

    def __get_output_repo(self):
        return self.__output_repo

    output_repo = property(__get_output_repo)

    def _enumerate_repos(self, repo_list=None):
        if repo_list is None:
            repo_list = ['config', 'input', 'work', 'output']
            
        for i, repo_name in enumerate(repo_list):
            yield i, getattr(self, f'{repo_name}_repo'), repo_name

    def _add_args(self):
        self.add_arg('--plot-level', type=str, choices=['NONE', 'INFO', 'DEBUG', 'TRACE'], help='Plot level for tracing')
        self.add_arg("--butler", dest='use_butler', action=argparse.BooleanOptionalAction, help='Whether to use Butler for data access.')
        # self.add_arg('--butler', action='store_true', dest='use_butler', help='Whether to use Butler for data access.')
        # self.add_arg('--no-butler', action='store_false', dest='use_butler', help='Whether to use Butler for data access.')

        # Register custom directories, these will specialize the work and output repos
        self.add_arg('--workdir', type=str, help='Work directory for the pipeline.')
        self.add_arg('--outdir', type=str, help='Output directory for the pipeline.')
        self.add_arg('--configrun', type=str, help='Run name for pfsConfig files.')
        self.add_arg('--configrundir', type=str, help='Run directory for pfsConfig files.')
        self.add_arg('--garun', type=str, help='Run name for the GA pipeline.')
        self.add_arg('--garundir', type=str, help='Run directory for the GA pipeline.')

        # Instantiate all repo types to register their command-line arguments
        for k in self.__repo_types:
            r = PfsGen3Repo(**self.__repo_types[k])
            r.add_args(self, ignore_duplicates=True)

        super()._add_args()

    def _init_from_args(self, args):

        self.__plot_level = self.get_arg('plot_level', args, self.__plot_level)
        if self.__plot_level is not None:
            level_map = {
                'NONE': Trace.PLOT_LEVEL_NONE,
                'INFO': Trace.PLOT_LEVEL_INFO,
                'DEBUG': Trace.PLOT_LEVEL_DEBUG,
                'TRACE': Trace.PLOT_LEVEL_TRACE
            }
            self.__plot_level = level_map[self.__plot_level]

        # Load the configuration, then override it with the command-line arguments.
        # Precedence: command-line arguments, configuration file, environment.
        if self.is_arg('config', args):
            config_files = self.get_arg('config', args)
            self.__config.load(config_files, ignore_collisions=True)

        self.__config.init_from_args(args)

        # The type of the repos depends on the configuration, so create them only now
        self.__use_butler = self.__config.use_butler

        self.__config_repo = self._create_config_repo()
        self.__input_repo = self._create_input_repo()
        self.__work_repo = self._create_work_repo()
        self.__output_repo = self._create_output_repo()

        # Initialize the repos from the command-line arguments that are specific
        # to the repos (filters, variables) and then set the directories from the
        # configuration, which already includes the command-line overrides.
        self._init_config_repo()
        self._init_input_repo()
        self._init_work_repo()
        self._init_output_repo()

        self._update_repo_directories(self.__config)

        super()._init_from_args(args)

    def get_command_name(self):
        """
        Returns the command name based on the script class name.

        Returns
        -------
        str
            Command name.
        """

        name = self.__class__.__name__.lower()
        name = name.replace('script', '')
        return f'gapipe-{name}'

    def _create_config(self):
        return GAPipelineConfig()

    def _create_config_repo(self):
        if self.__use_butler:
            repo = PfsGen3Repo(**self.__repo_types['butler_repo'])
        else:
            repo = PfsGen3Repo(**self.__repo_types['config_repo'])

        return repo

    def _create_input_repo(self):
        """
        Create a data repository connector to the file system.
        """

        # TODO: create different connectors here if working with
        #       data sets other than PFS

        if self.__use_butler:
            repo = PfsGen3Repo(**self.__repo_types['butler_repo'])
        else:
            repo = PfsGen3Repo(**self.__repo_types['input_repo'])

        return repo

    def _create_work_repo(self):
        repo = PfsGen3Repo(**self.__repo_types['work_repo'])

        return repo

    def _create_output_repo(self):
        repo = PfsGen3Repo(**self.__repo_types['output_repo'])

        return repo

    def _init_config_repo(self):
        # When configured, allow for certain input files to be missing
        # This is useful when the pipeline is run on a subset of data
        # This setting can be overridden in the command line

        self.__config_repo.ignore_missing_files = self.__config.ignore_missing_files
        self.__config_repo.init_from_args(self)

    def _init_input_repo(self):
        # When configured, allow for certain input files to be missing
        # This is useful when the pipeline is run on a subset of data
        # This setting can be overridden in the command line

        self.__input_repo.ignore_missing_files = self.__config.ignore_missing_files
        self.__input_repo.init_from_args(self)

    def _init_work_repo(self):
        # When configured, allow for certain input files to be missing
        # This is useful when the pipeline is run on a subset of data
        # This setting can be overridden in the command line

        self.__work_repo.ignore_missing_files = self.__config.ignore_missing_files
        self.__work_repo.init_from_args(self)

    def _init_output_repo(self):
        self.__output_repo.ignore_missing_files = self.__config.ignore_missing_files
        self.__output_repo.init_from_args(self)

    def _update_repo_directories(self, config):
        """
        Ensure the precedence of the configuration settings
        """
        
        #   1. Command-line arguments
        #   2. Configuration file
        #   3. Default values

        if config.use_butler:
            if config.butlerconfigdir is not None:
                self.__config_repo.set_variable('butlerconfigdir', config.butlerconfigdir)
                self.__input_repo.set_variable('butlerconfigdir', config.butlerconfigdir)
            if config.butlercollections is not None:
                self.__config_repo.set_variable('butlercollections', config.butlercollections)
                self.__input_repo.set_variable('butlercollections', config.butlercollections)
        else:
            self.__config_repo.set_variable('butlerconfigdir', None)
            self.__input_repo.set_variable('butlerconfigdir', None)
            self.__config_repo.set_variable('butlercollections', None)
            self.__input_repo.set_variable('butlercollections', None)

        if config.datadir is not None:
            self.__config_repo.set_variable('datadir', config.datadir)
        if config.configrundir is not None:
            # Set the special directory for pfsConfig files which might be
            # in a special directory for non-public data releases.
            self.__config_repo.set_variable('configrundir', config.configrundir)
        if config.configrun is not None:
            # Override  the run filter for pfsConfig files which might be in
            # a special directory for non-public data releases.
            self.__config_repo.filters.run.parse([ config.configrun ])

        if config.datadir is not None:
            self.__input_repo.set_variable('datadir', config.datadir)
        if config.rundir is not None:
            self.__input_repo.set_variable('rundir', config.rundir)
        if config.run is not None:
            self.__input_repo.filters.run.parse([ config.run ])

        if config.workdir is not None:
            self.__work_repo.set_variable('datadir', config.workdir)
        if config.rundir is not None:
            self.__work_repo.set_variable('rundir', config.rundir)
        if config.run is not None:
            self.__work_repo.filters.run.parse([ config.run ])
            self.__work_repo.defaults.run = config.run
        if config.garundir is not None:
            self.__work_repo.set_variable('garundir', config.garundir)
        if config.garun is not None:
            self.__work_repo.filters.garun.parse([ config.garun ])
            self.__work_repo.defaults.garun = config.garun

        if config.outdir is not None:
            self.__output_repo.set_variable('datadir', config.outdir)
        if config.garundir is not None:
            self.__output_repo.set_variable('garundir', config.garundir)
        if config.garun is not None:
            self.__output_repo.filters.garun.parse([ config.garun ])
            self.__output_repo.defaults.garun = config.garun

    def _log_repo_variables(self):
        for i, repo, name in self._enumerate_repos():
            logger.info(f'{name[0].upper()}{name[1:]} repository variables:')
            for k in repo.variables:
                logger.info(f'  {k}: {repo.get_resolved_variable(k)}')

    def _set_log_file_to_workdir(self):
        """
        Move the log file into the GA run directory of the work repository,
        unless the log file is set explicitly from the command-line. Call this
        from `prepare`, after the repositories are initialized and before the
        log file is opened.
        """

        if self.is_arg('log_file'):
            return

        def resolve(name):
            # Unresolved variables are returned as `$NAME`, treat them as not set
            value = self.work_repo.get_resolved_variable(name)
            if value is None or value == '' or '$' in value:
                return None
            else:
                return value

        workdir = resolve('datadir')
        garundir = resolve('garundir')

        if workdir is None:
            raise PipelineError('Cannot determine the location of the log file because the work directory is not set. '
                                'Set it with --workdir, in the config file or with GAPIPE_WORKDIR, or use --log-file.')

        logfile = os.path.basename(self.log_file if self.log_file is not None else self._get_default_log_file())
        if garundir is not None:
            self.log_file = os.path.join(workdir, garundir, logfile)
        else:
            self.log_file = os.path.join(workdir, logfile)

    def _load_obs_log_files(self, obs_logs_path):
        if isinstance(obs_logs_path, str):
            obs_logs_path = [ obs_logs_path ]

        obs_log = None

        for path in obs_logs_path:
            files = glob(path)
            for f in files:
                logger.info(f'Loading observation log from {f}.')

                columns = {
                    '# visit_id': pd.Int32Dtype(),
                    'pfs_design_id': str,
                    'sequence_name': pd.StringDtype(),
                    'issued_at': str,                  # HST
                    'avg_exptime': float,
                    'seeing_median': float,
                    'transparency_median': float,
                    'eet_b': float,
                    'eet_r': float,
                    'eet_n': float,
                    'eet_m': float
                }

                column_names = {

                }

                df = pd.read_csv(f,
                         delimiter=',',
                         header=0,
                         usecols=list(columns.keys()),
                         dtype=columns)

                # Rename all columns starting with '#' to remove the hash and
                # then use the mapping to rename the columns
                df.columns = df.columns.str.replace('# ', '', regex=False)

                # df['pfs_design_id'] = df['pfs_design_id'].map(lambda x: f'0x{int(x, 16):016x}')
                df['issued_at'] = df['issued_at'].map(lambda x: dateparser.parse(x))

                # Convert from HST to UTC
                tz = timedelta(hours=-10)
                df['issued_at'] = df['issued_at'].map(lambda x: x - tz)

                if obs_log is None:
                    obs_log = df
                else:
                    obs_log = pd.concat([obs_log, df], ignore_index=True)

        # Remove duplicates
        obs_log.drop_duplicates(subset=['visit_id'], inplace=True, keep='first')

        # Index by visit_id
        obs_log.set_index('visit_id', inplace=True)
        
        return obs_log

    def _load_obs_params_file(self, obs_params_file, obs_params_id, obs_params_visit):
        logger.info(f'Loading observation parameters from {obs_params_file}.')
        obs_params = pd.read_feather(obs_params_file)

        logger.info(f'Found {len(obs_params)} entries in observation parameter file.')

        if obs_params_id not in obs_params.columns:
            raise ValueError(f'ID column {obs_params_id} not found in observation parameter file.')
        if obs_params_visit not in obs_params.columns:
            raise ValueError(f'Visit column {obs_params_visit} not found in observation parameter file.')

        obs_params = obs_params.set_index(obs_params_id) 

        return obs_params

    def _load_stellar_params_file(self, stellar_params_file, stellar_params_id):
        # TODO: update this if multiple files are needed or the file format changes
        logger.info(f'Loading stellar parameters from {stellar_params_file}.')
        stellar_params = pd.read_feather(stellar_params_file)

        logger.info(f'Found {len(stellar_params)} entries in stellar parameter file.')

        if stellar_params_id not in stellar_params.columns:
            raise ValueError(f'ID column {stellar_params_id} not found in stellar parameter file.')

        stellar_params = stellar_params.set_index(stellar_params_id) 

        return stellar_params

    def _load_target_list_files(self, target_lists_files):
        """
        Load target list files from the netflow output directory.
        """

        target_list = None

        for target_lists_file in target_lists_files if isinstance(target_lists_files, list) else [target_lists_files]:
            for f in glob(target_lists_file):

                # Skip sky files because they're too large
                if f.endswith('sky.feather'):
                    logger.info(f'Skipping sky target list file {f}.')
                    continue
                
                logger.info(f'Loading target list from {f}.')

                df = pd.read_feather(f)

                if target_list is None:
                    target_list = df
                else:
                    target_list = pd.concat([target_list, df], ignore_index=True)

        if target_list is None:
            raise ValueError('Target list path is set, yet no target lists are found.')

        # Remove duplicates
        if target_list is not None:
            target_list.drop_duplicates(inplace=True)
            logger.info(f'Found {len(target_list)} unique entries in target list files.')

        return target_list

    def _find_matching_targets(self, target_list, obcode, objid, max_separation=0.1):
        # Find objects in the target lists.

        # The object can be present multiple times in the target list because we cross-match each input catalog
        # and store each match in the target list. However, only the primary occurance of the target will have
        # an obcode associated with. Yet, the values in the column __target_idx should match. We can use all
        # entries in the target list to load fluxes and magnitudes.

        # Some early runs of netflow used a cross-match radius too large, so we need to verify if duplicate
        # entries in the target list are actually duplicates or if they are wrong matches.

        # First, find the unique matching target based on obcode. For this, we need to look up the obcode from
        # the pfsConfig file.

        if obcode == 'N/A':
            # This is probably a calibration target
            mask = (target_list['targetid'] == objid)
        else:
            # Science targets always have a valid obcode but they can also be duplicates
            # so look up them by obcode and objid, but then verify the matches by looking up
            # other targets with the same targetid
            mask = (target_list['obcode'] == obcode) & (target_list['__target_idx'] == (objid & 0xFFFFFFFF))

        if np.sum(mask) == 0:
            raise Exception(f'No matching target found for obCode {obcode} and objId {objid}.')

        primary_target = np.where(mask)[0][0]
        target_idx = target_list.loc[primary_target, '__target_idx']
        primary_ra = target_list.loc[primary_target, 'RA']
        primary_dec = target_list.loc[primary_target, 'Dec']

        secondary_targets = []

        def is_matching_target(primary_target, secondary_target):
            # Calculate the separation between the primary and secondary target
            # and skip if they are too far apart because they are likely wrong matches
            secondary_ra = target_list.loc[secondary_target, 'RA']
            secondary_dec = target_list.loc[secondary_target, 'Dec']

            primary_coord = SkyCoord(ra=primary_ra * u.deg, dec=primary_dec * u.deg)
            secondary_coord = SkyCoord(ra=secondary_ra * u.deg, dec=secondary_dec * u.deg)
            separation = primary_coord.separation(secondary_coord)
            if separation.arcsec > max_separation:
                logger.warning(f'Separation between primary and secondary target with __target_idx {target_idx} is {separation.arcsec:.2f} arcsec, which is larger than the threshold. Skipping secondary target.')
                return False
            else:
                return True

        # Find secondary targets with the same targetid as the primary target.
        # This can happen when the same object is added with different obcodes but
        # for some reason the aren't merged. This can happen with older target lists.
        objid = target_list.loc[mask, 'targetid'].iloc[0]
        mask = (target_list['targetid'] == objid)
        for secondary_target in np.where(mask)[0]:
            if secondary_target == primary_target:
                continue
            elif is_matching_target(primary_target, secondary_target):
                secondary_targets.append(secondary_target)

        # Find other targets with matching __target_idx
        mask = (~target_list['__target_idx'].isna()) & (target_list['__target_idx'] == target_idx)
        for secondary_target in np.where(mask)[0]:
            # Skip primary target because we will use it to override other targets
            if secondary_target == primary_target:
                continue
            elif is_matching_target(primary_target, secondary_target):
                secondary_targets.append(secondary_target)

        return primary_target, secondary_targets

    def _estimate_flux_error(self, flux):
        """
        Fill-in value for missing photometric errors, flux is in nJy. It follows the shot noise
        and the factor of 2 is to roughly match the actual errors of PS1.
        """

        # TODO: use the real photometric errors once they are available

        return 2.0 * np.sqrt(flux)

    def _enumerate_target_list_fluxes(self, photometry, target_list, idx):
        for filter, config in photometry.items():
            if config.filter_name is None:
                filter_names = [filter]
            else:
                filter_names = config.filter_name if isinstance(config.filter_name, (list, tuple)) else [config.filter_name]
            
            # Search among possible filter names for the same instrument band
            for filter_name in filter_names:
                flux_found = False
                if f'{filter_name}_flux' in target_list.columns:
                    # The flux is available in it's own column
                    # ~np.isnan(target_list.loc[primary_target, f'{filter_name}_flux']):
                    flux = target_list.loc[idx, f'{filter_name}_flux'].item()
                    flux_err = target_list.loc[idx, f'{filter_name}_flux_err'].item()
                    flux_found = flux is not None and np.isfinite(flux)
                else:
                    for cc in [ c for c in target_list.columns if c.startswith('filter_')]:
                        if target_list.loc[idx, cc] == filter_name:
                            # The filter name is available in one of the bands
                            filter = cc[len('filter_'):]
                            flux = target_list.loc[idx, f'psf_flux_{filter}'].item()
                            flux_err = target_list.loc[idx, f'psf_flux_error_{filter}'].item()
                            flux_found = flux is not None and np.isfinite(flux)

                if flux_found:
                    break

            if flux_found and flux is not None and np.isfinite(flux):

                if flux_err is None or np.isnan(flux_err):
                    logger.warning(f'Flux error for filter {filter} is missing or NaN, setting it to 2 * sqrt(flux).')
                    flux_err = self._estimate_flux_error(flux)
                
                yield filter, config, flux, flux_err

    def _find_magnitudes_in_target_list(self, photometry, target_list, idx, magnitudes=None, force_update=False):
        # Check if any magnitudes with filter curves are defined in the config template
        # and if so, try to match them to the filters available in pfsConfig

        # TODO: the targets lists actually should have the magnitudes, not just the fluxes,
        #       but earlier netflow runs don't keep track of the column they're stored in and
        #       it's not straighforward to match the filter names, so for now we just look for
        #       fluxes in the target list.

        magnitudes = magnitudes if magnitudes is not None else defaultdict(SimpleNamespace)

        for filter, config, flux, flux_err in self._enumerate_target_list_fluxes(photometry, target_list, idx):
            # Set the config values based on the target list values
            if filter not in magnitudes or force_update:
                magnitudes[filter].flux = flux
                magnitudes[filter].flux_err = flux_err
                magnitudes[filter].mag, magnitudes[filter].mag_err = Physics.jy_to_abmag(1e-9 * flux, 1e-9 * flux_err)

        return magnitudes

    def _find_matching_assignment(self, assignments, obcode, objid):
        # Match with the assignments by obCode and objId
        if obcode == 'N/A':
            # This is a calibration target with a missing obCode
            assignments_idx = (assignments['targetid'] == (objid & 0xFFFFFFFF))
        else:
            # This is a science target, we also match by obcode
            assignments_idx = (assignments['obcode'] == obcode) # & (assignments['__target_idx'] == (objid & 0xFFFFFFFF))
        
        if np.sum(assignments_idx) == 0:
            logger.warning(f'No matching assignment found for obCode {obcode}.')
        elif np.sum(assignments_idx) > 1:
            logger.warning(f'Multiple matching assignments found for obCode {obcode}, taking the one with the highest stage.')

        return assignments_idx

    def prepare(self):
        super().prepare()