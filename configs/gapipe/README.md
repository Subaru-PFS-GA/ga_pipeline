Config files for Hilo custom runs go under `./hilo`

The rest of the configs should be organized according to the structure of the science platform:

`programs/S25A-OT02/2d/S25A_April2026` goes under `S25A-OT02/S25A_April2026`

List of files:

`common.sh` : this defines the location on the Butler repo as well as the Butler collection name.

* `GAPIPE_RUN` : name of the run
* `GAPIPE_RUNDIR` : directory for the run, sometimes different from name of run on Hilo server
* `GAPIPE_CONFIGRUN` : usually the same as `GAPIPE_RUN` for science platform runs, Hilo servers use a different run name for pfsConfig files
* `GAPIPE_CONFIGRUNDIR` : usually the same as `GAPIPE_RUNDIR` for science platform runs, Hilo servers use a different directory for pfsConfig files
* `GAPIPE_USE_BUTLER` : whether to use the Butler for this run or look up files using glob patterns
* `BUTLER_CONFIGDIR` : absolute path to directory containing butler.yaml
* `BUTLER_COLLECTIONS` : comma-separated list of Butler collections to use for this run

`garuns/*.sh` : these are the configs for each GA pipeline run that determine how visits and objects are selected. Objects can be filtered based on the obs logs, by visit number, catID, objID etc. For example, there can be a config for each pointing, each observing run per target, a config for a list of specific objects, etc.

`common.py` : This is the base config for the GA pipeline, it configures how RV fitting is performed.