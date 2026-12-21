#!/bin/bash

# Configure and execute the pipeline for a given field in batch mode
#
# Usage:
#
#   ./scripts/batch.sh <VERB> <PARAM_RUN> <PARAM_GARUN> --config <PARAM_CONFIG[0]> [<PARAM_CONFIG[1]> ...]
#
# Example:
#
#   ./scripts/batch.sh download S25A-OT02 S25A_April2026 dSph_dra_2025-03 --config b_mr
#   ./scripts/batch.sh extract S25A-OT02 S25A_April2026 dSph_dra_2025-03 --config b_mr
#   ./scripts/batch.sh configure S25A-OT02 S25A_April2026 dSph_dra_2025-03 --config b_mr
#   ./scripts/batch.sh submit S25A-OT02 S25A_April2026 dSph_dra_2025-03 --config b_mr
#   ./scripts/batch.sh catalog S25A-OT02 S25A_April2026 dSph_dra_2025-03 --config b_mr
#
#   This command will SOURCE the common config from
#       ./configs/gapipe/S25A-OT02/S25A_April2026/common.sh,
#   then load the field-specific config from
#       ./configs/gapipe/S25A-OT02/S25A_April2026/garuns/dSph_dra_2025-03.sh
#   and then run the gapipe-configure command with the configuration template
#       ./configs/gapipe/S25A-OT02/S25A_April2026/b_mr.py
#
# Arguments:
#
#   <VERB>: The action to perform. Must be one of:
#       * download: Download the pfsConfig and pfsCalibrated files for the visits
#       * extract: Extract the data from the PIPE2D run pfsCalibrated files
#       * configure: Generate the configuration files for the GAPIPE run
#       * run: Run the pipeline for the GAPIPE run
#       * submit: Submit the pipeline run to the batch system (if configured)
#       * catalog: Generate the catalog for the GAPIPE run
#   <PARAM_PROPOSAL>: The name of the PFS program to process the data from. This should match the
#       directory name in ./configs/gapipe/<PARAM_PROPOSAL>/<PARAM_RUN>/common.sh
#   <PARAM_RUN>: The name of the PIPE2D run to process the data from. This should
#       match the directory name in ./configs/gapipe/<PARAM_PROPOSAL>/<PARAM_RUN>/common.sh
#   <PARAM_GARUN>: The name of the GAPIPE run to create. This should match the
#       file name in ./configs/gapipe/<PARAM_PROPOSAL>/<PARAM_RUN>/garuns/<PARAM_GARUN>.sh
#   <PARAM_CONFIG>: The configuration templates to use for the gapipe-configure command.
#       This should match the file name in ./configs/gapipe/<PARAM_PROPOSAL>/<PARAM_RUN>/<PARAM_CONFIG>.py
#       Not used with the "extract" verb.

### Developer notes:

# NOTE: data from different PIPE2D runs cannot currently be combined into a single catalog!
# TODO: allow for specifying more than one pipeline configs

### End of developer notes

### Start of user config section -- costumize script behavior here

# Send any extra parameters for gapipe commands
# EXTRAPARAMS=""
# EXTRAPARAMS="--dry-run --log-level DEBUG --top 10"
# EXTRAPARAMS="--dry-run --log-level DEBUG"
# EXTRAPARAMS="--dry-run --debug"
# EXTRAPARAMS="--debug"
# EXTRAPARAMS="--log-level DEBUG"
# EXTRAPARAMS="--top 10"


# Skip processing entries
SKIP_BEFORE=
SKIP_AFTER=

# Skip submitting jobs that are already done
# This checks the existence of the output files pfsStar
SKIP_DONE=1

# Run in slurm, only applies to the gapipe-run command, only used with the "submit" verb
BATCH_PARAMS="--batch slurm --partition ${BATCH_PARTITION} --cpus 2 --mem 12G"

BATCH_PARTITION="v100"
BATCH_ARRAY_PARAMS="--array 0-31"

# BATCH_PARTITION="med"
# BATCH_ARRAY_PARAMS="--array 0-1023"

# This is the input product to the pipeline
# TODO: move this to the config files, use pfsCalibrated as default
DATA_PRODUCT="pfsCalibrated"
# DATA_PRODUCT="pfsMerged"
# DATA_PRODUCT="pfsArm"
# DATA_PRODUCT="detectorMap"

### End of user config section

declare -a PROPOSAL
declare -a RUN
declare -a RUNDIR
declare -a GARUN
declare -a GARUNDIR
declare -a CONFIGRUN
declare -a CONFIGRUNDIR
declare -a OBSLOGS
declare -a TARGETLISTS
declare -a ASSIGNMENTS
declare -a VISITS
declare -a CATID
declare -a OBJID

function unique_array() {
    local array=("$@")
    local unique_array=()
    local item
    for item in "${array[@]}"; do
        if [[ ! " ${unique_array[*]} " =~ " ${item} " ]]; then
            unique_array+=("$item")
        fi
    done
    printf '%s\n' "${unique_array[@]}" | sort | tr '\n' ' '
}

function get_config_files() {
    i=$1
    local config_files="./configs/gapipe/${PROPOSAL[$i]}/${RUN[$i]}/common.py"
    for config in "${PARAM_CONFIG[@]}"; do
        config_files="${config_files} ./configs/gapipe/${PROPOSAL[$i]}/${RUN[$i]}/${config}.py"
    done
    echo "$config_files"
}

function run_cmd() {
    cmd="$1"
    echo "About to run command:"
    echo "$cmd"
    
    # read -p "Proceed with command? [Y/n] " -n 1 -r
    # echo
    # if [[ ! $REPLY =~ ^[Yy]?$ ]]; then
    #     echo "Aborting."
    #     exit 1
    # fi
    
    eval "$cmd"
}

function load_script_config() {
    # Load main config file
    echo "Loading configuration for run $PARAM_RUN."
    source ./configs/gapipe/${PARAM_PROPOSAL}/${PARAM_RUN}/common.sh
}

function load_gapipe_config() {
    # Load the GAPIPE config file
    echo "Loading configuration for ${PARAM_GARUN}."
    source ./configs/gapipe/${PARAM_PROPOSAL}/${PARAM_RUN}/garuns/${PARAM_GARUN}.sh

    echo "Number of configuration entries: ${#GARUN[@]}"
}

function run_extract() {
    # Combine all visits from all configuration entries into a single array
    ALL_VISITS=()
    for i in "${!VISITS[@]}"; do
        ALL_VISITS+=(${VISITS[$i]})
    done

    echo "Extracting data for ${#ALL_VISITS[@]} visits."

    UNIQUE_VISITS=($(unique_array "${ALL_VISITS[@]}"))
    echo "Found ${#UNIQUE_VISITS[@]} unique visits in the obs logs."

    # TODO: rewrite this to generate file list and sbatch script
    #       instead of submit jobs from python

    # TODO: limit extract to certain catIDs or objIDs
    # TODO: limit extract to certain visits

    echo "Data directory: $GAPIPE_DATADIR/$GAPIPE_RUNDIR"
    if [[ $GAPIPE_USE_BUTLER -eq 1 ]]; then
        echo "Using butler."
        echo "Butler directory: $BUTLER_CONFIGDIR"
        echo "Butler collections: $BUTLER_COLLECTIONS"
    else
        echo "Not using butler."
    fi

    cmd=$(cat <<EOF
gapipe-repo extract-product PfsCalibrated,PfsSingle \
    --visit ${UNIQUE_VISITS[*]} \
    --yes ${EXTRAPARAMS} ${BATCH_PARAMS}
EOF
    )

    run_cmd "$cmd"
}

function run_download() {
    # Download the data from the science platform
    # Note, that it requires a working Butler setup to query the location of the
    # files and butler.yaml and gen3.sqlite have to be downloaded manually
    # Also note, that the download command works with the butler only because
    # there is no way to figure out the file paths without it.

    i=$1

    UNIQUE_VISITS=($(unique_array "${VISITS[$i]}"))
    echo "Found ${#UNIQUE_VISITS[@]} visits in the obs logs."
    echo "${UNIQUE_VISITS[@]}"

    # Query the database for the pfsConfig files

    cmd=$(cat <<EOF
gapipe-repo find-product PfsConfig \
    --visit ${UNIQUE_VISITS[@]} \
    --butler \
    --format path \
    | sed "s|${GAPIPE_DATADIR}/||g" \
    > "run/${GARUN[$i]}_pfsConfig.txt"
EOF
    )
    run_cmd "$cmd"

    # Download the pfsConfig files using wget

    cmd=$(cat <<EOF
wget \
    -i "run/${GARUN[$i]}_pfsConfig.txt" \
    --header="Authorization: Bearer ${PFSSP_TOKEN}" \
    --base "https://hscpfs.mtk.nao.ac.jp/fileaccess/pfs/programs/${PROPOSAL[$i]}/2d/" \
    -P ${GAPIPE_DATADIR} \
    --no-host-directories \
    --cut-dirs=5 -x -c
EOF
    )
    run_cmd "$cmd"

    # Query the database for the $DATA_PRODUCT files

    cmd=$(cat <<EOF
gapipe-repo find-product $DATA_PRODUCT \
    --visit ${UNIQUE_VISITS[@]} \
    --catid ${CATID[$i]} \
    --objid ${OBJID[$i]} \
    --butler \
    --format path \
    | sed "s|${GAPIPE_DATADIR}/||g" \
    > "run/${GARUN[$i]}_${CATID[$i]}_${DATA_PRODUCT}.txt"
EOF
    )
    run_cmd "$cmd"

    # Generate the sbatch script for downloading the $DATA_PRODUCT files in parallel

    cat > "run/${GARUN[$i]}_${CATID[$i]}_${DATA_PRODUCT}.sh" <<EOF
#!/bin/bash
#SBATCH --job-name=gapipe_download
#SBATCH --output=logs/%x-%A_%a.out
#SBATCH --time=02:00:00
#SBATCH --partition=${BATCH_PARTITION}
#SBATCH --cpus-per-task=2
#SBATCH --mem=4G

# run it as sbatch --array=0-7 run/${GARUN[$i]}_${CATID[$i]}_${DATA_PRODUCT}.sh

FILELIST="run/${GARUN[$i]}_${CATID[$i]}_${DATA_PRODUCT}.txt"
TASK_ID="\$SLURM_ARRAY_TASK_ID"
NUM_TASKS="\$SLURM_ARRAY_TASK_COUNT"

echo "Task \$TASK_ID of \$NUM_TASKS starting"

# Read file list with line numbers
lineno=0
while read -r url; do
    lineno=\$((lineno + 1))

    # Check if this line belongs to this task
    mod=\$(( (lineno - 1) % NUM_TASKS ))
    if [[ \$mod -eq \$TASK_ID ]]; then
        echo "Task \$TASK_ID downloading line \$lineno: \$url"
        wget --header="Authorization: Bearer ${PFSSP_TOKEN}" \\
            "https://hscpfs.mtk.nao.ac.jp/fileaccess/pfs/programs/${PROPOSAL[$i]}/2d/\$url" \\
            -P "${GAPIPE_DATADIR}/" \\
            --no-host-directories \\
            --cut-dirs=5 -x -c --tries 42
    fi

done < "\${FILELIST}"
EOF

    echo "run/${GARUN[$i]}_${CATID[$i]}_${DATA_PRODUCT}.sh" " has been generated."
    echo "run it as `sbatch --array=0-7 run/${GARUN[$i]}_${CATID[$i]}_${DATA_PRODUCT}.sh`"

    # Submit the batch job array for downloading the $DATA_PRODUCT files

    cmd=$(cat <<EOF
sbatch --array=0-7 run/${GARUN[$i]}_${CATID[$i]}_${DATA_PRODUCT}.sh
EOF
    )
    # run_cmd "$cmd"
}

function run_configure() {
    i=$1

    config_files="$(get_config_files $i)"
    
    cmd=$(cat <<EOF
gapipe-configure \
    --config ${config_files} \
    --yes ${EXTRAPARAMS} \
    --obs-logs ${UNIQUE_OBSLOGS} \
    --target-lists ${UNIQUE_TARGETLISTS} \
    --configrundir "${CONFIGRUNDIR}" \
    --configrun "${CONFIGRUN}" \
    --run "${RUN[$i]}" \
    --rundir "${RUNDIR[$i]}" \
    --garun "${GARUN[$i]}" \
    --garundir "${GARUNDIR[$i]}" \
    --visit ${UNIQUE_VISITS[@]} \
    --catid ${UNIQUE_CATIDS[@]} \
    --objid ${OBJID[$i]}
EOF
    )
    run_cmd "$cmd"
}

function run_run() {
    i=$1

    # Run the pipeline for the given field
        cmd=$(cat <<EOF
gapipe-run \
    --yes ${EXTRAPARAMS} ${BATCH_PARAMS} \
    --configrundir "${CONFIGRUNDIR}" \
    --configrun "${CONFIGRUN}" \
    --run "${RUN[$i]}" \
    --rundir "${RUNDIR[$i]}" \
    --garun "${GARUN[$i]}" \
    --garundir "${GARUNDIR[$i]}" \
    --visit ${UNIQUE_VISITS} \
    --catid ${UNIQUE_CATIDS} \
    --objid ${OBJID[$i]}
EOF
    )
    run_cmd "$cmd"
}

function run_submit() {
    i=$i

    config_file_list="run/${GARUN[$i]}_${CATID[$i]}_GAPipelineConfig.txt"
    filtered_file_list="run/${GARUN[$i]}_${CATID[$i]}_GAPipelineConfig_filtered.txt"
    output_file_list="run/${GARUN[$i]}_${CATID[$i]}_PfsStar.txt"
    sbatch_script="run/run_${GARUN[$i]}_${CATID[$i]}.sh"

    # Look up the pipeline config yaml files and submit them as an array of batch jobs
    cmd=$(cat <<EOF
gapipe-repo find-product GAPipelineConfig \
    --yes ${EXTRAPARAMS} \
    --configrundir "${CONFIGRUNDIR}" \
    --configrun "${CONFIGRUN}" \
    --run "${RUN[$i]}" \
    --rundir "${RUNDIR[$i]}" \
    --garun "${GARUN[$i]}" \
    --garundir "${GARUNDIR[$i]}" \
    --catid ${UNIQUE_CATIDS} \
    --objid ${OBJID[$i]} \
    --format path \
    > "${config_file_list}"
EOF
    )
    run_cmd "$cmd"

    echo "Pipeline config file list generated: ${config_file_list}"

    if [[ $SKIP_DONE -eq 1 ]]; then
        echo "Skipping jobs that are already done"

        # Look up the output files to see which jobs have already been completed
        cmd=$(cat <<EOF
gapipe-repo find-product PfsStar \
    --yes ${EXTRAPARAMS} \
    --configrundir "${CONFIGRUNDIR}" \
    --configrun "${CONFIGRUN}" \
    --run "${RUN[$i]}" \
    --rundir "${RUNDIR[$i]}" \
    --garun "${GARUN[$i]}" \
    --garundir "${GARUNDIR[$i]}" \
    --catid ${UNIQUE_CATIDS} \
    --objid ${OBJID[$i]} \
    --format path \
    > "${output_file_list}"
EOF
        )
        run_cmd "$cmd"

        echo "Output file list generated: ${output_file_list}"

        # Generate the difference of the pipeline config file list and the output file list

        if [[ -s "${output_file_list}" ]]; then
            awk '
function stem(path, f) {
f=path
sub(/^.*\//, "", f)
sub(/\.[^.]+$/, "", f)
return f
}

FNR==NR { exclude[stem($0)]; next }
!(stem($0) in exclude)
' "${output_file_list}" "${config_file_list}" > "${filtered_file_list}"
            
            echo "Filtered pipeline config file list generated: ${filtered_file_list}"
            config_file_list="${filtered_file_list}"
        fi
    fi

    # Generate the sbatch script for processing the pipeline config files in parallel

    config_file_count=$(wc -l < "${config_file_list}")
    if [[ $config_file_count -eq 0 ]]; then
        echo "No pipeline config files to process, skipping."
        return
    else
        echo "Total pipeline config files to process: $config_file_count"
    fi

    cat > "${sbatch_script}" <<EOF
#!/bin/bash
#SBATCH --job-name=gapipe_run
#SBATCH --output=logs/%x-%A_%a.out
#SBATCH --time=04:00:00
#SBATCH --partition=${BATCH_PARTITION}
#SBATCH --cpus-per-task=2
#SBATCH --mem=12G
#SBATCH --overcommit

# run it as sbatch --array=0-7 ${sbatch_script}

set -e

FILELIST="${config_file_list}"
TASK_ID="\$SLURM_ARRAY_TASK_ID"
NUM_TASKS="\$SLURM_ARRAY_TASK_COUNT"

echo "Task \$TASK_ID of \$NUM_TASKS starting"

# Read file list with line numbers
lineno=0
while read -r path; do
    lineno=\$((lineno + 1))

    # Replace the extension in path from .yaml to .log
    logpath=\${path%.yaml}.log

    # Check if this line belongs to this task
    mod=\$(( (lineno - 1) % NUM_TASKS ))
    if [[ \$mod -eq \$TASK_ID ]]; then
        echo "Task \$TASK_ID running line \$lineno: \$path"
        gapipe-run \\
            --config \$path \\
            --no-log-to-console \\
            --log-file \$logpath
    fi

done < "\${FILELIST}"
EOF

    echo "${sbatch_script}" " has been generated."

    # Submit the batch job array

    cmd=$(cat <<EOF
sbatch ${BATCH_ARRAY_PARAMS} ${sbatch_script}
EOF
    )
    run_cmd "$cmd"
}

function run_catalog() {
    j=$1

    config_files="$(get_config_files $j)"

    # Generate the catalog for the given field for each catId
    for catid in ${UNIQUE_CATIDS[*]}; do
        echo "Generating catalog for catID $catid"
        gapipe-catalog \
            --config ${config_files} \
            --obs-log ${UNIQUE_OBSLOGS[*]} \
            --target-lists ${UNIQUE_TARGETLISTS[*]} \
            --assignments ${UNIQUE_ASSIGNMENTS[*]} \
            --configrundir "${CONFIGRUNDIR}" \
            --configrun "${CONFIGRUN}" \
            --run "${RUN[$j]}" \
            --rundir "${RUNDIR[$j]}" \
            --garun "${GARUN[$j]}" \
            --garundir "${GARUNDIR[$j]}" \
            --visit ${UNIQUE_VISITS[*]} \
            --include-missing-objects \
            --catid $catid ${EXTRAPARAMS}
    done
}

function run_export() {
    i=$1

    file_list="run/${GARUN[$i]}_pfsStarCatalog.txt"

    cmd=$(cat <<EOF
gapipe-repo find-product PfsStarCatalog \
    --yes ${EXTRAPARAMS} \
    --configrundir "${CONFIGRUNDIR}" \
    --configrun "${CONFIGRUN}" \
    --run "${RUN[$i]}" \
    --rundir "${RUNDIR[$i]}" \
    --garun "${GARUN[$i]}" \
    --garundir "${GARUNDIR[$i]}" \
    --catid ${UNIQUE_CATIDS} \
    --objid ${OBJID[$i]} \
    --format path \
    > "${file_list}"
EOF
    )
    run_cmd "$cmd"

    echo "Catalog file list generated: ${file_list}"

    while read -r path; do
        # Get the path to the file relative to $GAPIPE_OUTDIR
        relpath=${path#"$GAPIPE_OUTDIR/"}
        dir=$(dirname "$relpath")

        mkdir -p "${GAPIPE_EXPORTDIR}/${dir}"
        cp "$path" "${GAPIPE_EXPORTDIR}/${dir}/"

        echo "Exported catalog from $relpath"
    done < "${file_list}"
}

function main_loop() {

    echo "Starting main loop over ${#GARUN[@]} configuration entries."

    # Iterate over the configuration entries and run the gapipe-config script for
    # each catalog entry.
    for i in "${!GARUN[@]}"; do

        # # Skip entries outside the specified range
        if [ -n "$SKIP_BEFORE" ] && [ $i -lt $SKIP_BEFORE ]; then
            echo "Skipping entry $i before $SKIP_BEFORE"
            continue
        fi

        if [ -n "$SKIP_AFTER" ] && [ $i -ge $SKIP_AFTER ]; then
            echo "Skipping entry $i after $SKIP_AFTER"
            continue
        fi

        # Limit to a single object for testing
        # OBJID[$i]="0x0000000200003a7e"

        # Get the list of unique values for each of the configuration parameters
        UNIQUE_OBSLOGS=$(unique_array "${OBSLOGS[$i]}")
        UNIQUE_TARGETLISTS=$(unique_array "${TARGETLISTS[$i]}")
        UNIQUE_ASSIGNMENTS=$(unique_array "${ASSIGNMENTS[$i]}")
        UNIQUE_VISITS=$(unique_array "${VISITS[$i]}")
        UNIQUE_CATIDS=$(unique_array "${CATID[$i]}")

        echo "Running GAPIPE for entry $i:"
        echo "  Input directory: $GAPIPE_DATADIR/$RUNDIR"
        echo "  Work directory: $GAPIPE_WORKDIR/$GAPIPE_RUNDIR"
        echo "  Output directory: $GAPIPE_OUTDIR/$GAPIPE_RUNDIR"
        echo "  PROPOSAL: ${PROPOSAL[$i]}"
        echo "  RUN: ${RUN[$i]}"
        echo "  RUNDIR: ${RUNDIR[$i]}"
        echo "  CONFIGRUN: $CONFIGRUN"
        echo "  CONFIGRUNDIR: $CONFIGRUNDIR"
        echo "  GARUN: ${GARUN[$i]}"
        echo "  GARUNDIR: ${GARUNDIR[$i]}"
        echo "  VISITS: ${UNIQUE_VISITS}"
        echo "  CATID: ${UNIQUE_CATIDS}"
        echo "  OBJID: ${OBJID[$i]}"

        if [[ $GAPIPE_USE_BUTLER -eq 1 ]]; then
            echo "Using butler."
            echo "  BUTLER_CONFIGDIR: $BUTLER_CONFIGDIR"
            echo "  BUTLER_COLLECTIONS: $BUTLER_COLLECTIONS"

    #     echo "The following collections are available in the butler repo:"
    #     python <<EOF
    # from lsst.daf.butler import Butler
    # butler = Butler('$DATADIR/ssp/${PROPOSAL[$i]}/2d', writeable=False)
    # print(butler.registry.queryCollections())
    # EOF

        else
            echo "Not using butler for entry $i."
        fi

        case $PARAM_VERB in
            "download")
                run_download $i
                ;;
            "configure")
                run_configure $i
                ;;
            "run")
                run_run $i
                ;;
            "submit")
                run_submit $i
                ;;
            "catalog")
                run_catalog $i
                ;;
            "export")
                run_export $i
                ;;
            *)
                echo "Invalid verb: $PARAM_VERB. Must be one of: extract, configure, run, submit, catalog."
                exit 1
                ;;
        esac

    done
}

set -e

# Process command line arguments

PARAM_VERB="$1" && shift
PARAM_PROPOSAL="$1" && shift
PARAM_RUN="$1" && shift
PARAM_GARUN="$1" && shift
PARAM_CONFIG=()

# Parse positional and prefixed arguments
arg_index=0
while [[ $# -gt 0 ]]; do
    case "$1" in
        --config)
            shift
            while [[ $# -gt 0 ]] && [[ "$1" != --* ]]; do
                PARAM_CONFIG+=("$1")
                shift
            done
            continue
            ;;
        -*)
            echo "Unknown option: $1"
            exit 1
            ;;
    esac
    shift
done

# Set variables that are used in the config files based on the command line arguments

GAPIPE_PROPOSAL="${PARAM_PROPOSAL}"
GAPIPE_RUN="${PARAM_RUN}"
GAPIPE_CONFIG="${PARAM_CONFIG[0]}"

echo "PARAM_VERB=${PARAM_VERB}"
echo "PARAM_PROPOSAL=${PARAM_PROPOSAL}"
echo "PARAM_RUN=${PARAM_RUN}"
echo "PARAM_GARUN=${PARAM_GARUN}"
echo "PARAM_CONFIG=${PARAM_CONFIG[@]}"
echo "GAPIPE_PROPOSAL=${GAPIPE_PROPOSAL}"
echo "GAPIPE_RUN=${GAPIPE_RUN}"
echo "GAPIPE_CONFIG=${GAPIPE_CONFIG}"

case $PARAM_VERB in
    "download")
        load_script_config
        load_gapipe_config
        main_loop
        ;;
    "extract")
        load_script_config
        load_gapipe_config
        run_extract
        ;;
    "configure")
        load_script_config
        load_gapipe_config
        main_loop
        ;;
    "run")
        load_script_config
        load_gapipe_config
        # BATCH_PARAMS=""
        main_loop
        ;;
    "submit")
        # make sure we're not already inside a slurm job
        # if [[ -n "$SLURM_JOB_ID" ]]; then
        #     echo "Error: Cannot run with verb 'submit' inside a slurm job. Please run with verb 'run' instead."
        #     exit 1
        # fi

        load_script_config
        load_gapipe_config
        main_loop
        ;;
    "catalog")
        load_script_config
        load_gapipe_config
        main_loop
        ;;
    "export")
        load_script_config
        load_gapipe_config
        main_loop
        ;;
    *)
        echo "Invalid verb: $PARAM_VERB. Must be one of: extract, configure, run, submit, catalog."
        exit 1
        ;;
esac

set +e
