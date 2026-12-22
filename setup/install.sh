#!/bin/bash

# This script is used to install the PFS GA Pipeline software stack.
#
# Usage example:
#
#   ./setup/install.sh --debug -d /path/to/install/dir --source
#
# To successfully run this script, you have to have ssh access to github.com with an ssh
# key served by an ssh agent to avoid entering passwords multiple times during the installation.
# Please refer to https://docs.github.com/en/authentication/connecting-to-github-with-ssh

# TODO: allow installing gapipe as package (conda and/or eups)
# TODO: write generated files into the log
# TODO: update git repos when re-running installer
# TODO: add --quiet switch to suppress conda progress

# TODO: create tmp directory used as scratch for chemfit

# Defaults
GAPIPE_DEBUG=0                                  # 1 for debugging
GAPIPE_UPGRADE=0                                # 1 for upgrading an existing installation
GAPIPE_LOGLEVEL=3                               # Console log level
GAPIPE_FORCE=0                                  # Force installation
GAPIPE_ROOT="$(realpath "${HOME}")/pfs/gapipe"  # Installation directory, can be overridden by command-line argument
GAPIPE_TAG="master"                             # Git tag/branch to install
GAPIPE_PACKAGE="SOURCE"                         # Install from source instead of package
GAPIPE_CONDA_DIR="./stack/conda"                # Conda installation directory, relative to GAPIPE_ROOT
GAPIPE_CONDA_ENV="gapipe"                       # Conda environment name, when not using LSST
GAPIPE_LSST=1                                   # 1 for installing on the LSST stack
GAPIPE_BASICATLAS=1                             # 1 for installing BasicATLAS and its build environment
GAPIPE_KURUCZ_TORCH=1                           # 1 for installing kurucz-torch and its environment
LSST_VERSION="w.2026.14"                        # LSST version to install, if GAPIPE_LSST is set to 1
LSST_DIR="./stack"                              # LSST installation directory, relative to GAPIPE_ROOT
LSST_CONDA_DIR="./conda"                        # LSST conda installation directory, relative to LSST_DIR
LSST_CONDA_ENV=""                               # LSST conda environment name, if GAPIPE_LSST is set to 1
PFS_PIPE2D_VERSION="w.2026.14"                  # PFS PIPE2D version to install, if GAPIPE_LSST is set to 1
PFS_EUPS_PKGROOT="https://hscpfs.mtk.nao.ac.jp/pfs-drp-2d/Linux64"
LSST_EUPS_RETRIES=3                             # Attempts of each eups distrib install, EUPS itself does not retry downloads
LSST_EUPS_RETRY_WAIT=60                         # Seconds to wait between the attempts

# Conda environments. Each environment has a directory under setup/envs with
#   conda.txt       conda packages to create the environment from (conda --file format)
#   pip.txt         optional, pip requirements installed after the conda packages
#   etc/conda/      optional, activation and deactivation scripts copied into the environment
# All conda packages are installed from CONDA_CHANNEL only, ignoring the channels of .condarc.
CONDA_CHANNEL="conda-forge"
GAPIPE_ENV_DIR="gapipe"                         # Environment directory of gapipe, relative to setup/envs
GAPIPE_CONDA_SPEC="conda.txt"                   # Conda packages of the standalone gapipe environment
LSST_CONDA_SPEC="lsst.txt"                      # Conda packages added to the LSST conda environment

# BasicATLAS build environment
ATLAS_BUILD_ENV="atlas-build"                   # Conda environment name
ATLAS_BUILD_ENV_DIR="atlas-build"               # Environment directory, relative to setup/envs
GAPIPE_BASICATLAS_LINELISTS=1                   # 1 for downloading and processing the BasicATLAS line lists
GAPIPE_BASICATLAS_RESTARTS=0                    # 1 for the restart grids restarts/restarts.h5 (in git) and restarts/light.h5 (Google Drive)
BASICATLAS_PATCH="basicatlas.patch"             # Patch of the BasicATLAS scripts, in the environment directory
BASICATLAS_RESTARTS_GDRIVE_ID="1xBhLEdUBZTjtHHg110FVH6G-rYFaPHTk"  # Google Drive file ID of restarts/light.h5

# kurucz-torch environment
KURUCZ_CONDA_ENV="kurucz-torch"                 # Conda environment name
KURUCZ_ENV_DIR="kurucz-torch"                   # Environment directory, relative to setup/envs
KURUCZ_TORCH_LATEST=0                           # 1 for the latest (untested) torch and CUDA instead of the pinned versions
KURUCZ_CUDA_VERSION="12.6"                      # CUDA version the environment is solved for (CONDA_OVERRIDE_CUDA), so it installs without a GPU

# kurucz-torch spectrum service settings written into configs/kurucz-torch/default of ga_pipeline.
# Empty values are set after parsing the arguments, because they depend on GAPIPE_ROOT.
# The data files are supplied separately, these are placeholders until they are installed.
KURUCZ_LINE_LIST=""                             # Default: $GAPIPE_ROOT/data/kurucz-torch/linelist.h5
KURUCZ_ATMOSPHERE_GRID=""                       # Default: $GAPIPE_ROOT/data/kurucz-torch/restarts/light.h5
KURUCZ_SERVICE_TOKEN=""                         # Default: gapipe-<short host name>

# Observation data locations
# Set these variables before running the installer. This will be the default
# values that are written to your environment configuration script.
GAPIPE_DATAROOT="$(realpath "${HOME}")/pfs/data/programs"
GAPIPE_OBSLOGDIR="$(realpath "${HOME}")/pfs/Subaru-PFS/spt_ssp_observation"
GAPIPE_TARGETINGDIR="$(realpath "${HOME}")/pfs/targeting"

# Configure a single data reduction run as an example
GAPIPE_DATADIR="$GAPIPE_DATAROOT/S25A-OT02/2d"
GAPIPE_RUN="S25A_November2025"
GAPIPE_RUNDIR="S25A_November2025"
GAPIPE_CONFIGRUN="S25A_November2025"
GAPIPE_CONFIGRUNDIR="S25A_November2025"
GAPIPE_GARUNDIR="S25A_November2025"
GAPIPE_GARUN="S25A_November2025"

BUTLER_CONFIGDIR="${GAPIPE_DATADIR}"
BUTLER_COLLECTIONS="${BUTLER_CONFIGDIR}:${GAPIPE_RUNDIR}"

# Library github URLs and tags. For PFSSPEC, install all submodules with the same tag.
# datamodel is installed as source because the eups package does not contain the most
# up-to-date version of GA extensions yet.
DATAMODEL_GITHUB="Subaru-PFS/datamodel"
DATAMODEL_GIT_TAG="tickets/DAMD-162"
GACOMMON_GITHUB="Subaru-PFS-GA/ga_common"
GACOMMON_GIT_TAG="$GAPIPE_TAG"
PFSSPEC_GITHUB="Subaru-PFS-GA/ga_pfsspec"
PFSSPEC_GIT_TAG="$GAPIPE_TAG"
GAPIPE_GITHUB="Subaru-PFS-GA/ga_pipeline"
GAPIPE_GIT_TAG="$GAPIPE_TAG"
BASICATLAS_GITHUB="Subaru-PFS-GA/BasicATLAS"
BASICATLAS_GIT_TAG="master"
CHEMFIT_GITHUB="Subaru-PFS-GA/ga_chemfit"
CHEMFIT_GIT_TAG="u/dobos/classes"
KURUCZ_TORCH_GITHUB="Subaru-PFS-GA/kurucz-torch"
KURUCZ_TORCH_GIT_TAG="master"

function print_header() {
    echo "=================================================="
    echo "   PFS GA Pipeline Installer                      "
    echo "   (c) 2019-2026 Laszlo Dobos & the PFS GA team   "
    echo "=================================================="
}

# Parse command-line arguments
function parse_args() {

    while (( "$#" )); do
        case "$1" in
        --debug)
            GAPIPE_DEBUG=1
            GAPIPE_LOGLEVEL=4
            shift
            ;;
        --upgrade)
            GAPIPE_UPGRADE=1
            shift
            ;;
        -f|--force)
            GAPIPE_FORCE=1
            shift
            ;;
        -d|--dir)
            GAPIPE_ROOT="$(realpath "$2")"
            shift 2
            ;;
        -t|--tag)
            GAPIPE_TAG="$2"
            GACOMMON_GIT_TAG="$GAPIPE_TAG"
            PFSSPEC_GIT_TAG="$GAPIPE_TAG"
            GAPIPE_GIT_TAG="$GAPIPE_TAG"
            CHEMFIT_GIT_TAG="$GAPIPE_TAG"
            KURUCZ_TORCH_GIT_TAG="$GAPIPE_TAG"
            shift 2
            ;;
        --conda-dir)
            GAPIPE_CONDA_DIR="$2"
            LSST_CONDA_DIR="$2"
            shift 2
            ;;
        -e|--env|--conda-env)
            GAPIPE_CONDA_ENV="$2"
            LSST_CONDA_ENV="$2"
            shift 2
            ;;
        --lsst)
            GAPIPE_LSST=1
            shift
            ;;
        --no-lsst)
            GAPIPE_LSST=0
            shift
            ;;
        --basic-atlas)
            GAPIPE_BASICATLAS=1
            shift
            ;;
        --no-basic-atlas)
            GAPIPE_BASICATLAS=0
            shift
            ;;
        --basic-atlas-linelists)
            GAPIPE_BASICATLAS_LINELISTS=1
            shift
            ;;
        --no-basic-atlas-linelists)
            GAPIPE_BASICATLAS_LINELISTS=0
            shift
            ;;
        --basic-atlas-restarts)
            GAPIPE_BASICATLAS_RESTARTS=1
            shift
            ;;
        --no-basic-atlas-restarts)
            GAPIPE_BASICATLAS_RESTARTS=0
            shift
            ;;
        --kurucz-torch)
            GAPIPE_KURUCZ_TORCH=1
            shift
            ;;
        --no-kurucz-torch)
            GAPIPE_KURUCZ_TORCH=0
            shift
            ;;
        --kurucz-torch-latest)
            GAPIPE_KURUCZ_TORCH=1
            KURUCZ_TORCH_LATEST=1
            shift
            ;;
        --kurucz-cuda)
            KURUCZ_CUDA_VERSION="$2"
            shift 2
            ;;
        --source)
            GAPIPE_PACKAGE="SOURCE"
            shift
            ;;
        --conda)
            GAPIPE_PACKAGE="CONDA"
            shift
            ;;
        --eups)
            GAPIPE_PACKAGE="EUPS"
            shift
            ;;
        --) # end argument parsing
            shift
            break
            ;;
        -h|--help)
            print_usage
            exit 0
            ;;
        *) # stop on anything unknown, rather than install with the defaults
            echo "Unknown option: $1" >&2
            echo "Run $0 --help for the list of options." >&2
            exit 1
            ;;
        esac
    done
}

function print_usage() {
    echo "Usage: $0 [options]"
    echo "Options:"
    echo "  -h, --help            Show this help and exit"
    echo "  --debug               Enable debug mode"
    echo "  -d, --dir <dir>       Installation directory (default: $GAPIPE_ROOT)"
    echo "  --upgrade             Upgrade an existing installation: update the conda environments,"
    echo "                        reset the repositories to the latest commit, rebuild BasicATLAS"
    echo "  -f, --force           Install into an existing directory and complete an interrupted"
    echo "                        installation: run lsstinstall again, update the conda environments,"
    echo "                        clone incomplete repositories again, run the init scripts again,"
    echo "                        rebuild BasicATLAS. Completed downloads, EUPS packages and local"
    echo "                        changes of the repositories are kept."
    echo "  -t, --tag <tag>       Git tag/branch to install (default: $GAPIPE_TAG)"
    echo "  --conda-dir <dir>     Conda installation directory (default: $GAPIPE_CONDA_DIR)"
    echo "  -e, --env <env>       Conda environment name (default: $GAPIPE_CONDA_ENV)"
    echo "  --source              Install from source instead of package"
    echo "  --conda               Install as a conda package (not implemented yet)"
    echo "  --eups                Install as an EUPS package (not implemented yet)"
    echo "  --lsst                Install on the LSST stack (default: enabled)"
    echo "  --no-lsst             Install on its own conda stack (default: disabled)"
    echo "  --basic-atlas         Install BasicATLAS and its build environment (default: enabled)"
    echo "  --no-basic-atlas      Do not install BasicATLAS"
    echo "  --basic-atlas-linelists"
    echo "                        Download and process the BasicATLAS line lists (default: enabled)"
    echo "  --no-basic-atlas-linelists"
    echo "                        Skip the line lists, when they are supplied separately"
    echo "  --basic-atlas-restarts"
    echo "                        Install the BasicATLAS restart grids restarts.h5 and light.h5"
    echo "  --no-basic-atlas-restarts"
    echo "                        Exclude the restart grids, not even downloaded (default)"
    echo "  --kurucz-torch        Install kurucz-torch and its environment (default: enabled)"
    echo "  --no-kurucz-torch     Do not install kurucz-torch"
    echo "  --kurucz-torch-latest Install kurucz-torch with the latest torch and CUDA instead of"
    echo "                        the pinned versions (untested, for hardware newer than the V100)"
    echo "  --kurucz-cuda <ver>   CUDA version the kurucz-torch environment is solved for, also on"
    echo "                        machines without a GPU (default: $KURUCZ_CUDA_VERSION)"
}

function print_summary() {
    echo "Please run the following command to activate the GAPIPE environment:"
    echo "  cd ${GAPIPE_ROOT}/src/ga_pipeline && source ./bin/init"

    if [[ $GAPIPE_KURUCZ_TORCH -eq 1 ]]; then
        echo
        echo "To activate the kurucz-torch environment, run:"
        echo "  cd ${GAPIPE_ROOT}/src/kurucz-torch && source ./bin/init"
        echo "The settings of the kurucz-torch spectrum service are in"
        echo "  ${GAPIPE_ROOT}/src/ga_pipeline/configs/kurucz-torch/default"
        echo "Install the line list and the atmosphere grid at the paths given in model-setup.yaml:"
        echo "  ${KURUCZ_LINE_LIST}"
        echo "  ${KURUCZ_ATMOSPHERE_GRID}"
    fi

    if [[ $GAPIPE_BASICATLAS -eq 1 ]]; then
        echo
        echo "BasicATLAS is built in ${GAPIPE_ROOT}/src/BasicATLAS"
        if [[ $GAPIPE_BASICATLAS_LINELISTS -eq 0 ]]; then
            echo "The line lists were not downloaded, install them under data/ of BasicATLAS."
        fi
    fi
}

function init_logging() {
    # Initialize log file for the installation commands
    INSTALL_LOG_DIR="$(join_path "${GAPIPE_ROOT}" "logs")"
    INSTALL_COMMANDS_LOG="$(join_path "${INSTALL_LOG_DIR}" "commands.log")"
    INSTALL_MESSAGES_LOG="$(join_path "${INSTALL_LOG_DIR}" "install.log")"

    mkdir -p "${INSTALL_LOG_DIR}"
    echo "# Logging started at $(date)" >> "${INSTALL_COMMANDS_LOG}"
    echo "# Logging started at $(date)" >> "${INSTALL_MESSAGES_LOG}"
}

function log_message() {
    local level="$1"
    local message="$2"
    
    # If log level is less than or equal to the current log level, print the message
    if [[ $GAPIPE_LOGLEVEL -lt $level ]]; then
        return
    fi

    dt="$(date '+%Y-%m-%d %H:%M:%S')"

    if [[ -n $INSTALL_MESSAGES_LOG ]]; then
        case "$level" in
            4) echo "$dt [DEBG] $message" >> "$INSTALL_MESSAGES_LOG" ;;
            3) echo "$dt [INFO] $message" >> "$INSTALL_MESSAGES_LOG" ;;
            2) echo "$dt [WARN] $message" >> "$INSTALL_MESSAGES_LOG" ;;
            1) echo "$dt [ERRR] $message" >> "$INSTALL_MESSAGES_LOG" ;;
            *) echo "$message" >> "$INSTALL_MESSAGES_LOG" ;;
        esac
    fi

    case "$level" in
        4)
            echo -e "$dt \033[1;34m[DEBG]\033[0m $message"
            ;;
        3)
            echo -e "$dt \033[1;34m[INFO]\033[0m $message"
            ;;
        2)
            echo -e "$dt \033[1;33m[WARN]\033[0m $message"
            ;;
        1)
            echo -e "$dt \033[1;31m[ERRR]\033[0m $message"
            ;;
        *)
            echo "$message"
            ;;
    esac
}

function log_debug() {
    log_message "4" "$1"
}

function log_info() {
    log_message "3" "$1"
}
function log_warning() {
    log_message "2" "$1"
}
function log_error() {
    log_message "1" "$1"
}

function print_args() {
    # Loop over all bash variables of the installer and print them
    log_info "Installation parameters:"
    # Never print anything that looks like a secret (e.g. PFSSP_TOKEN inherited from the environment)
    for var in $(compgen -v \
                 | grep -E '^(GAPIPE|LSST|PFS|ATLAS|KURUCZ|DATAMODEL|GACOMMON|PFSSPEC|BASICATLAS|CHEMFIT)_|^CONDA_CHANNEL$' \
                 | grep -vE 'TOKEN|SECRET|PASSW'); do
        value="${!var}"
        if [[ -n "$value" ]]; then
            log_info "  $var: $value"
        else
            log_info "  $var: (not set)"
        fi
    done
}

function join_path() {
    local result=""
    for part in "$@"; do
        # If part is empty, skip
        [[ -z "$part" ]] && continue
        # If part is absolute, reset result
        if [[ "$part" = /* ]]; then
            result="$part"
        else
            if [[ -z "$result" ]]; then
                result="$part"
            else
                result="${result%/}/$part"
            fi
        fi
    done
    echo "$result"
}

function run_cmd() {
    # Run a command and log its output

    cmd=$1
    log_file="$2"

    # Log the command into the installation command file
    log_debug "Running command: ${cmd}"
    if [[ -n $INSTALL_COMMANDS_LOG ]]; then
        echo "# Running command at $(date)" >> "${INSTALL_COMMANDS_LOG}"
        echo "${cmd}" >> "${INSTALL_COMMANDS_LOG}"
    fi
    
    # If a log file is specified, redirect output into it
    if [[ -n $log_file ]]; then
        log_file=$(join_path "${INSTALL_LOG_DIR}" "${log_file}")
        echo "\$ cd $PWD" >> "$log_file"
        echo "\$ ${cmd}" >> "$log_file"

        cmd=""${cmd}" 2>&1 | tee -a \"$log_file\""
    fi
    
    # Temporarily disable exit on error to capture the exit status
    # Use pipefail so that the status is the command's, not tee's
    set +e
    set -o pipefail
    eval "${cmd}"
    local status=$?
    set +o pipefail
    set -e

    # Log and error message if the status in non-zero
    if [[ $status -ne 0 ]]; then
        log_error "Command returned with non-zero status $status"
    fi

    return $status
}

function download_file() {
    # Download a file from a URL
    # $1: URL
    # $2: target file name

    url="$1"
    target_file="$2"

    log_info "Downloading file from ${url} to $(realpath "${target_file}")."
    run_cmd \
        "curl -fsSL \"${url}\" -o \"${target_file}\"" \
        "download.log"
}

function ensure_command() {
    # Check if a command is available, and exit with an error message if not

    cmd="$1"

    if ! command -v "${cmd}" &> /dev/null; then
        log_error "Command ${cmd} is not available. Please install it and try again."
        exit 1
    fi
}

function ensure_github_ssh() {
    # Try to ssh to github.com with the default settings and check if the connection is successful
    ssh git@github.com 2>&1 | grep -q "successfully authenticated" && {
        log_info "SSH key is available for GitHub access."
        return 0
    } || {
        log_error "SSH key is not available for GitHub access. Please set up your SSH key."
        exit 1
    }
}

function git_clone() {
    # Clone the GitHub repository

    # $1: repository name
    # $2: target directory
    # $3: use SSH (1 for yes, 0 for https)

    repo_name="$1"
    target_dir="$2"
    use_ssh="$3"

    if [[ "$use_ssh" -eq 1 ]]; then
        url="git@github.com:${repo_name}.git"
    else
        url="https://github.com/${repo_name}.git"
    fi

    log_info "Cloning repository ${repo_name} from ${url} into ${target_dir}."
    run_cmd \
        "git clone --recursive \"${url}\" \"${target_dir}\"" \
        "git_clone_$(basename "$repo_name").log"

    run_cmd "pushd \"${target_dir}\" > /dev/null"
    run_cmd "git config pull.ff only"
    run_cmd "popd > /dev/null"
}

function is_git_checkout() {
    # Return 0 if a directory is the top of a git repository with a commit checked
    # out and a non-empty index. An interrupted clone has neither: git writes the
    # index when the checkout finishes.
    # $1: directory

    local dir="$1"
    local top

    # Make sure the repository is the directory itself, not one above it
    top="$(git -C "${dir}" rev-parse --show-toplevel 2> /dev/null)" || return 1
    [[ "$(realpath "${top}")" == "$(realpath "${dir}")" ]] || return 1

    git -C "${dir}" rev-parse --verify --quiet HEAD > /dev/null 2>&1 || return 1
    [[ -n "$(git -C "${dir}" ls-files 2> /dev/null | head -n 1)" ]]
}

function check_module_dir() {
    # Make sure that an existing module directory is a complete git checkout. With
    # --force, an incomplete one, e.g. an interrupted clone, is removed so that it is
    # cloned again; without --force, the installation stops. A complete checkout is
    # left as it is.
    # $1: directory

    local dir="$1"

    if [[ ! -d "${dir}" ]] || is_git_checkout "${dir}"; then
        return 0
    fi

    if [[ $GAPIPE_FORCE -eq 1 ]]; then
        log_warning "${dir} is not a complete git checkout, probably an interrupted clone. Removing it to clone it again, --force is set."
        run_cmd "rm -rf \"${dir}\""
    else
        log_error "${dir} is not a complete git checkout, probably an interrupted clone. Run the installer with --force to clone it again."
        exit 1
    fi
}

function init_missing_submodules() {
    # Initialize the submodules that are missing, e.g. after an interrupted recursive
    # clone, and check them out to the given branch. Submodules that are already
    # checked out are not changed.
    # Assume the git repo is the current working directory
    # $1: branch to check the initialized submodules out to

    local branch="$1"
    local repo_name
    local sm_path
    repo_name="$(basename "$(pwd)")"

    # git submodule status marks the submodules that are not initialized with -
    for sm_path in $(git submodule status 2> /dev/null | awk '/^-/ {print $2}'); do
        log_info "Initializing missing submodule ${sm_path} of ${repo_name}."
        run_cmd "git submodule update --init --recursive -- \"${sm_path}\"" "git_submodule_${repo_name}.log"
        run_cmd "git -C \"${sm_path}\" checkout \"${branch}\"" "git_submodule_${repo_name}.log"
    done
}

function git_checkout() {
    # Check out the specified git tag
    # Assume the git repo is the current working directory

    # $1: git tag

    git_tag="$1"
    repo_name=$(basename "$(pwd)")

    log_info "Checking out tag ${git_tag} for ${repo_name}"
    run_cmd \
        "git checkout \"${git_tag}\"" \
        "git_checkout_$(basename "$repo_name").log"
}

function git_fetch() {
    # Fetch the latest changes from the remote repository
    # Assume the git repo is the current working directory

    repo_name=$(basename "$(pwd)")

    log_info "Fetching latest changes for ${repo_name}"
    run_cmd \
        "git fetch" \
        "git_fetch_$(basename "$repo_name").log"
}

function git_pull() {
    # Pull the latest changes from the remote repository
    # Assume the git repo is the current working directory

    repo_name=$(basename "$(pwd)")

    log_info "Pulling latest changes for ${repo_name}"
    run_cmd "git config pull.ff only"
    run_cmd \
        "git pull" \
        "git_pull_$(basename "$repo_name").log"
}

function git_reset() {
    # Reset the current branch to the latest commit from origin
    # Assume the git repo is the current working directory

    branch_name="$1"
    repo_name=$(basename "$(pwd)")

    log_info "Reseting repo ${repo_name} to latest commit from origin/${branch_name}"
    run_cmd \
        "git reset --hard \"origin/${branch_name}\"" \
        "git_reset_$(basename "$repo_name").log"
}

function is_git_tag() {
    # Check if the specified git tag exists in the current repository
    # Assume the git repo is the current working directory

    git_tag="$1"

    run_cmd "git show-ref --tags --quiet --verify \"refs/tags/${git_tag}\""
    return $?
}

function is_git_branch() {
    # Check if the specified git branch exists in the current repository
    # Assume the git repo is the current working directory

    git_branch="$1"

    run_cmd "git show-ref --heads --quiet --verify \"refs/heads/${git_branch}\""
    return $?
}

function git_checkout_or_update() {
    # If the specified git tag is already checked out, do nothing.
    # If already on the branch, pull the latest changes.
    # If on a different tag or commit, check out the specified tag.
    # If on a different branch, switch to the specified tag.

    git_tag="$1"
    repo_name=$(basename "$(pwd)")

    git_fetch

    if is_git_tag "${git_tag}"; then
        git_checkout "${git_tag}"
    elif is_git_branch "${git_tag}"; then
        # To handle the case when the branches have diverged (due to rebase, etc.)
        # we make sure that the branch is reset to the lastest commit from origin
        git_checkout "${git_tag}"
        git_reset "${git_tag}"
    else
        log_error "Git tag or branch ${git_tag} does not exist in repository ${repo_name}."
        exit 1
    fi
}

function get_conda_dir() {
    # Return the conda directory

    conda_dir=$(join_path "${GAPIPE_ROOT}" "${GAPIPE_CONDA_DIR}")
    if [[ -d "${conda_dir}" ]]; then
        conda_dir=$(realpath "${conda_dir}")
    fi
    echo "${conda_dir}"
}

function install_conda() {
    # Install Miniforge silently. Miniforge is configured for conda-forge only.

    conda_dir="$1"

    log_info "Conda installation not found. Installing Miniforge into ${conda_dir}."

    log_info "Downloading Miniforge3 installer."
    download_file \
        "https://github.com/conda-forge/miniforge/releases/latest/download/Miniforge3-Linux-x86_64.sh" \
        "./miniforge.sh"

    log_info "Executing Miniforge3 installer."
    run_cmd \
        "bash ./miniforge.sh -b -p \"${conda_dir}\"" \
        "miniforge_install.log"

    log_info "Removing Miniforge3 installer."
    run_cmd "rm -f ./miniforge.sh"
}

function check_conda_dir() {
    # Make sure that an existing conda directory contains conda. With --force, an
    # interrupted Miniforge installation is removed, so that it is installed again,
    # but only if it has no environments yet. Otherwise the installation stops.
    # $1: conda directory

    local conda_dir="$1"

    if [[ ! -d "${conda_dir}" || -x "${conda_dir}/bin/conda" ]]; then
        return 0
    fi

    if [[ $GAPIPE_FORCE -eq 1 && -z "$(ls -A "${conda_dir}/envs" 2> /dev/null)" ]]; then
        log_warning "${conda_dir} does not contain conda, probably an interrupted installation. Removing it to install conda again, --force is set."
        run_cmd "rm -rf \"${conda_dir}\""
    else
        log_error "${conda_dir} does not contain conda, probably an interrupted installation. Run the installer with --force to install conda again, or remove the directory."
        exit 1
    fi
}

function update_conda() {
    log_warning "Updating the conda installation itself is not implemented yet, skipping."
}

function get_env_dir() {
    # Return the directory of the environment definition files under setup/envs

    env_dir_name="$1"
    echo "$(join_path "${SCRIPT_DIR}" "envs" "${env_dir_name}")"
}

function get_conda_env_prefix() {
    # Return the directory of a conda environment of a conda installation
    # Environments are always addressed by their directory so that the envs_dirs
    # setting of the user's .condarc cannot redirect them.

    conda_dir="$1"
    env_name="$2"

    echo "$(join_path "${conda_dir}" "envs" "${env_name}")"
}

function is_conda_env() {
    # Check if the conda environment exists in the conda installation

    conda_dir="$1"
    env_name="$2"

    env_prefix="$(get_conda_env_prefix "${conda_dir}" "${env_name}")"

    # conda writes conda-meta/history when a transaction ends and uses it as the
    # marker of an environment, so an environment whose creation was interrupted
    # does not count and is created again
    if [[ -f "${env_prefix}/conda-meta/history" ]]; then
        log_debug "Conda environment ${env_name} exists in ${conda_dir}."
        return 0
    else
        log_debug "Conda environment ${env_name} does not exist in ${conda_dir}."
        return 1
    fi
}

function create_conda_env() {
    # Create a conda environment from a conda spec file (conda --file format)
    # using the conda of the installation directly, no activation needed.

    conda_dir="$1"
    env_name="$2"
    spec_file="$3"

    env_prefix="$(get_conda_env_prefix "${conda_dir}" "${env_name}")"

    log_info "Creating conda environment ${env_name} from ${spec_file}."
    run_cmd \
        "\"${conda_dir}/bin/conda\" create --yes --quiet --override-channels -c \"${CONDA_CHANNEL}\" --prefix \"${env_prefix}\" --file \"${spec_file}\"" \
        "conda_create_${env_name}.log"
}

function update_conda_env() {
    # Install or update the packages of a conda spec file in an existing conda environment

    conda_dir="$1"
    env_name="$2"
    spec_file="$3"

    env_prefix="$(get_conda_env_prefix "${conda_dir}" "${env_name}")"

    log_info "Updating conda environment ${env_name} from ${spec_file}."
    run_cmd \
        "\"${conda_dir}/bin/conda\" install --yes --quiet --override-channels -c \"${CONDA_CHANNEL}\" --prefix \"${env_prefix}\" --file \"${spec_file}\"" \
        "conda_update_${env_name}.log"
}

function ensure_conda_env() {
    # Create a conda environment, or update it, from its directory under setup/envs,
    # then install its pip requirements, if any.
    #
    # $1: conda installation directory
    # $2: conda environment name
    # $3: environment directory with the spec files
    # $4: conda spec file name in the environment directory
    # $5: update policy of an existing environment:
    #       upgrade  update only when --upgrade is set (default)
    #       always   update every time, used for the LSST environment
    # $6: create policy of a missing environment:
    #       create   create the environment (default)
    #       never    the environment must exist, e.g. created by the LSST installer

    conda_dir="$1"
    env_name="$2"
    env_dir="$3"
    spec_name="$4"
    update_policy="${5:-upgrade}"
    create_policy="${6:-create}"

    spec_file="$(join_path "${env_dir}" "${spec_name}")"
    pip_file="$(join_path "${env_dir}" "pip.txt")"

    if [[ ! -f "${spec_file}" ]]; then
        log_error "Conda spec file ${spec_file} does not exist."
        exit 1
    fi

    if is_conda_env "${conda_dir}" "${env_name}"; then
        # Updating installs the packages that are missing, e.g. after an interrupted update
        if [[ "${update_policy}" == "always" || $GAPIPE_UPGRADE -eq 1 || $GAPIPE_FORCE -eq 1 ]]; then
            update_conda_env "${conda_dir}" "${env_name}" "${spec_file}"
        else
            log_info "Conda environment ${env_name} already exists, skipping. Use --upgrade or --force to update it."
            return 0
        fi
    elif [[ "${create_policy}" == "never" ]]; then
        log_error "Conda environment ${env_name} does not exist in ${conda_dir}."
        exit 1
    else
        create_conda_env "${conda_dir}" "${env_name}" "${spec_file}"
    fi

    if [[ -f "${pip_file}" ]]; then
        install_pip_requirements "${conda_dir}" "${env_name}" "${pip_file}"
    fi
}

function install_conda_env_hooks() {
    # Copy the activation and deactivation scripts of an environment directory
    # into the conda environment

    conda_dir="$1"
    env_name="$2"
    env_dir="$3"

    env_prefix="$(get_conda_env_prefix "${conda_dir}" "${env_name}")"

    for hook in activate.d deactivate.d; do
        hook_dir="$(join_path "${env_dir}" "etc/conda/${hook}")"
        if [[ -d "${hook_dir}" ]]; then
            log_info "Installing ${hook} scripts into conda environment ${env_name}."
            run_cmd "mkdir -p \"${env_prefix}/etc/conda/${hook}\""
            run_cmd "cp \"${hook_dir}\"/*.sh \"${env_prefix}/etc/conda/${hook}/\""
        fi
    done
}

function activate_conda_env() {
    # Activate a conda environment

    conda_dir="$1"
    conda_env="$2"

    log_info "Activating conda environment ${conda_env}."
    run_cmd "source \"${conda_dir}/bin/activate\" \"${conda_env}\""
}

function deactivate_conda_env() {
    # Deactivate the current conda environment

    log_info "Deactivating current conda environment."
    run_cmd "conda deactivate"
}

function install_pip_requirements() {
    # Install a pip requirements file into a conda environment
    # Call the python of the environment directly instead of activating it, because
    # the activation scripts of the LSST environment interfere with pip.

    conda_dir="$1"
    env_name="$2"
    req_file="$3"

    env_prefix="$(get_conda_env_prefix "${conda_dir}" "${env_name}")"

    log_info "Installing pip requirements from ${req_file} into conda environment ${env_name}."
    run_cmd \
        "\"${env_prefix}/bin/python\" -m pip install --quiet --no-color --no-input -r \"${req_file}\"" \
        "pip_install_${env_name}.log"
}

function get_lsst_dir() {
    # Return the directory of the LSST stack

    lsst_dir=$(join_path "${GAPIPE_ROOT}" "${LSST_DIR}")
    lsst_dir=$(realpath "${lsst_dir}")
    echo "${lsst_dir}"
}

function get_lsst_conda_dir {
    # Return the directory of the LSST conda environment

    lsst_conda_dir=$(join_path "$(get_lsst_dir)" "${LSST_CONDA_DIR}")
    if [[ -d "${lsst_conda_dir}" ]]; then
        lsst_conda_dir=$(realpath "${lsst_conda_dir}")
    fi
    echo "${lsst_conda_dir}"
}

function get_lsst_version() {
    echo "${LSST_VERSION}" | sed 's/\./_/g'
}

function get_lsst_conda_env() {
    # If the LSST env name is not set, figure out the LSST stack version from the
    # git tag and return the default name of the conda environment. This is adopted
    # from the official LSST stack installation script.

    lsst_version="$(get_lsst_version)"

    if [[ -z "${LSST_CONDA_ENV}" ]]; then
        lsst_version=$(curl -ksS \
            "https://eups.lsst.codes/stack/src/tags/${lsst_version}.list" \
            | grep '^#CONDA_ENV=' | cut -d= -f2)
        
        if [[ -z "$lsst_version" ]]; then
            log_error "Failed to retrieve LSST conda environment name. Check if the version is valid."
            exit 1
        fi
        LSST_CONDA_ENV="lsst-scipipe-${lsst_version}"
    fi

    echo "${LSST_CONDA_ENV}"
}

function reset_eups() {
    run_cmd "unset EUPS_DIR EUPS_PATH EUPS_PKGROOT EUPS_SHELL SETUP_EUPS"
    run_cmd "unset CONDA_DEFAULT_ENV CONDA_EXE CONDA_PREFIX CONDA_PROMPT_MODIFIER CONDA_PYTHON_EXE CONDA_SHLVL"
}

function run_shebangtron() {
    # Fix shebang lines in the installed scripts
    run_cmd "curl -sSL \"https://raw.githubusercontent.com/lsst/shebangtron/main/shebangtron\" | python"
}

function is_eups_package_installed() {
    # Return 0 if an EUPS package is installed with any of the given versions or tags
    # $1: package name, remaining arguments: versions or tags

    local package="$1"
    shift

    # eups list <package> lists the versions and tags of that package only
    local listing
    listing="$(eups list "${package}" 2> /dev/null)" || return 1

    local v
    for v in "$@"; do
        if grep -qwF -- "${v}" <<< "${listing}"; then
            return 0
        fi
    done
    return 1
}

function eups_distrib_install() {
    # Run eups distrib install, with retries. EUPS downloads the packages without
    # retrying. The packages that an attempt installed are kept, so the next attempt,
    # or a rerun of the installer, only downloads the packages that are still missing.
    # $1: package name, remaining arguments: passed to eups distrib install

    local package="$1"
    shift

    local attempt
    for (( attempt = 1; attempt <= LSST_EUPS_RETRIES; attempt++ )); do
        if run_cmd "eups distrib install ${package} $*" "eups_install.log"; then
            return 0
        fi
        if (( attempt < LSST_EUPS_RETRIES )); then
            log_warning "Installing EUPS package ${package} failed (attempt ${attempt} of ${LSST_EUPS_RETRIES}), retrying in ${LSST_EUPS_RETRY_WAIT} s."
            sleep "${LSST_EUPS_RETRY_WAIT}"
        fi
    done

    log_error "Installing EUPS package ${package} failed after ${LSST_EUPS_RETRIES} attempts. Run the installer again with --force to continue."
    exit 1
}

function install_lsst_eups_packages() {
    # Install the LSST packages using EUPS

    tag="$(echo "$1" | sed 's/\./_/g')"
    pkgs="$2"
    from_source=false

    # Installing the LSST packages
    if [[ "${from_source}" == true ]]; then
        log_error "Installing EUPS packages from source is not implemented yet."
        exit 2
    fi

    # Install the packages using EUPS by tag
    for package in ${pkgs}; do
        if is_eups_package_installed "${package}" "${tag}"; then
            log_info "EUPS package ${package} is already installed. Skipping."
        else
            log_info "Installing EUPS package $package $tag"
            eups_distrib_install "${package}" -t "${tag}" --no-server-tags
        fi
    done

    run_shebangtron
}

function install_lsst() {
    # Install the LSST stack

    # This function closely replicates the PFS drp install script, which in turn calls
    # the LSST install script.
    
    lsst_dir="$1"
    lsst_conda_dir="$2"
    lsst_env="$3"
    lsst_version="$4"
    
    log_info "LSST stack directory is set to ${lsst_dir}."
    log_info "LSST conda environment is set to ${lsst_env}."

    # Create installation directories
    run_cmd "mkdir -p \"${lsst_dir}\""
    run_cmd "mkdir -p \"${lsst_dir}/bin\""
    run_cmd "pushd \"${lsst_dir}\" > /dev/null"

    # Download the installer script
    log_info "Downloading LSST installation script."
    download_file "https://ls.st/lsstinstall" ./lsstinstall
    run_cmd "chmod u+x lsstinstall"

    # Patch the installer script to ignore server certificate errors and set
    # quiet mode for conda. Use git apply because patch is not always installed.
    # The patch is made against scripts/lsstinstall, hence -p2. The ceiling keeps
    # git from finding a repository above the stack directory, in which case it
    # would silently skip the file.
    log_info "Patching LSST installation script."
    run_cmd "GIT_CEILING_DIRECTORIES=\"$(dirname "$(pwd)")\" git apply -p2 \"${SCRIPT_DIR}/lsstinstall.patch\""
    
    # Run the install script
    log_info "Running LSST installation script. This will take a while."

    # Set the SCONSFLAGS to use more threads when compiling from source
    export SCONSFLAGS="-j $NUMTHREADS"

    reset_eups
    run_cmd \
        "./lsstinstall -T \"${lsst_version}\" -p \"${lsst_conda_dir}\" -e \"${lsst_env}\"" \
        "lsstinstall.log"

    run_cmd "popd > /dev/null"

    if ! is_lsst_installed "${lsst_dir}" "${lsst_conda_dir}" "${lsst_env}"; then
        log_error "LSST installation is incomplete, see lsstinstall.log."
        exit 1
    else
        log_info "LSST installation completed successfully."
    fi
}

function is_lsst_installed() {
    # Return 0 if the LSST installation is complete: lsstinstall writes the
    # load scripts last, and conda writes conda-meta/history when an
    # environment is created completely
    # $1: LSST directory, $2: conda directory, $3: conda environment name

    [[ -f "$1/loadLSST.bash" && -f "$2/envs/$3/conda-meta/history" ]]
}

function upgrade_lsst() {
    log_info "Upgrading the LSST stack is not implemented yet."
}

function activate_lsst_conda_env() {
    # Activate the LSST conda environment and set up the EUPS environment

    conda_dir="$1"
    conda_env="$2"

    log_info "Activating LSST conda environment ${conda_env} with EUPS."
    reset_eups
    run_cmd "source \"${conda_dir}/bin/activate\" \"${conda_env}\""
    run_cmd "export EUPS_PKGROOT=\"$PFS_EUPS_PKGROOT|$(cat "$EUPS_PATH/pkgroot")\""
}

function deactivate_lsst_conda_env() {
    # Deactivate the LSST conda environment and reset the EUPS environment

    log_info "Deactivating LSST conda environment."
    run_cmd "conda deactivate"
    reset_eups
}

function install_pfs_eups_packages() {
    # Install the LSST packages using EUPS
    
    version="$1"
    pkgs="$2"
    from_source=false

    # Installing the LSST packages
    if [[ "${from_source}" == true ]]; then
        log_error "Installing EUPS packages from source is not implemented yet."
        exit 2
    fi      

    # Install the packages using EUPS by version number
    # Here version is the LSST version, e.g. w.2025.23, including dots and not underscores
    # A package also counts as installed with the LSST tag of the same week, e.g. w_2025_23,
    # which is how afw is installed as a dependency of the LSST packages.
    for package in ${pkgs}; do
        if is_eups_package_installed "${package}" "${version}" "${version//./_}"; then
            log_info "EUPS package ${package} is already installed. Skipping."
        else
            log_info "Installing EUPS package $package $version"
            eups_distrib_install "${package}" "${version}"
        fi
    done

    run_shebangtron
}

function install_module_source()
{
    # Clone and check out a git repository
    # Assume already in the src directory

    module="$1"
    repo="$2"
    tag="$3"

    log_info "Installing and configuring ${module} from source."

    # Remove an interrupted clone with --force, so that it is cloned again
    check_module_dir "${module}"

    # If the module directory doesn't exist, clone the repository
    if [[ ! -d "${module}" ]]; then
        git_clone "${repo}" ${module} 1
            
        run_cmd "pushd ${module} > /dev/null"
        git_checkout "${tag}"

        run_cmd "popd > /dev/null"
        log_info "Finished installing ${module}."
    elif [[ -d "${module}" && $GAPIPE_UPGRADE -eq 1 ]]; then
        log_info "Module ${module} already exists, but --upgrade option is set. Proceeding with upgrade."

        run_cmd "pushd ${module} > /dev/null"
        git_checkout_or_update "${tag}"

        run_cmd "popd > /dev/null"
        log_info "Finished upgrading module ${module}."
    else
        log_info "Module ${module} already exists. Skipping cloning."
    fi
}

function install_pfsspec_conda() {
    echo "Installing pfsspec as a conda package is not implemented yet." >/dev/stderr
    exit -2
}

function install_pfsspec_eups() {
    echo "Installing pfsspec as an EUPS package is not implemented yet." >/dev/stderr
    exit -2
}


function generate_pfsspec_env_file() {
    # Generate the gapipe environment config file

    conda_dir=$(get_conda_dir)

    cat > ./configs/envs/default.sh <<EOF
export PYTHONPATH=""

export PFSSPEC_LSST="${GAPIPE_LSST}"
export PFSSPEC_CONDAPATH="${conda_dir}"
export PFSSPEC_CONDAENV="${GAPIPE_CONDA_ENV}"
export PFSSPEC_ROOT="${GAPIPE_ROOT}/src/ga_pfsspec"
export PFSSPEC_DATA="${GAPIPE_ROOT}/data/pfsspec"

# Register the dependencies that are installed from source
export PFSSPEC_MODULES=\\
"datamodel:${GAPIPE_ROOT}/src/datamodel:python"
EOF
}

function install_pfsspec_source() {
    # Clone and check out the ga_pfsspec repository and generate
    # the environment configuration file to initilize PFSSPEC
    # Assume we are already in the src directory

    log_info "Installing and configuring pfsspec from source."

    # Remove an interrupted clone with --force, so that it is cloned again
    check_module_dir "ga_pfsspec"

    local cloned=0
    if [[ ! -d "ga_pfsspec" ]]; then
        cloned=1
        git_clone "${PFSSPEC_GITHUB}" ga_pfsspec 1

        run_cmd "pushd ga_pfsspec > /dev/null"
        git_checkout "${PFSSPEC_GIT_TAG}"

        # Generate the default pfsspec environment
        generate_pfsspec_env_file

        # Check out each submodule to the HEAD of the current branch
        log_info "Checking out submodules for pfsspec."
        run_cmd "bash ./bin/checkout ${PFSSPEC_GIT_TAG}" "checkout_pfsspec.log"

        # Initialize the pfsspec environment in a new shell in order to generate the symlinks
        log_info "Initializing the pfsspec environment."

        # Source the init script into a new shell in order to set up the
        # source code symlinks etc.
        run_cmd "bash -c \"source ./bin/init\"" "init_pfsspec.log"

        run_cmd "popd > /dev/null"
        log_info "Finished installing pfsspec."
    elif [[ -d "ga_pfsspec" && $GAPIPE_UPGRADE -eq 1 ]]; then
        log_info "pfsspec repository already exists, but --upgrade option is set. Proceeding with upgrade."

        run_cmd "pushd ga_pfsspec > /dev/null"
        git_checkout_or_update "${PFSSPEC_GIT_TAG}"

        # Check out each submodule to the HEAD of the current branch
        log_info "Updating submodules for pfsspec."
        run_cmd "bash ./bin/pull" "pull_pfsspec.log"

        run_cmd "popd > /dev/null"
        log_info "Finished upgrading pfsspec."
    else
        log_info "pfsspec repository already exists. Skipping cloning."
    fi

    # With --force, complete the installation of an existing repository, which
    # might have been interrupted after cloning: initialize missing submodules,
    # generate the environment file if it is missing, run the init script again.
    if [[ -d "ga_pfsspec" && $GAPIPE_FORCE -eq 1 && $cloned -eq 0 ]]; then
        log_info "Completing the pfsspec installation, --force is set."
        run_cmd "pushd ga_pfsspec > /dev/null"

        init_missing_submodules "${PFSSPEC_GIT_TAG}"

        if [[ ! -f "./configs/envs/default.sh" ]]; then
            generate_pfsspec_env_file
        else
            log_info "pfsspec environment file configs/envs/default.sh already exists, keeping it."
        fi

        log_info "Initializing the pfsspec environment."
        run_cmd "bash -c \"source ./bin/init\"" "init_pfsspec.log"

        run_cmd "popd > /dev/null"
    fi
}

function install_basicatlas_source() {
    # Install BasicATLAS from source
    # Assume already in the src directory

    log_info "Setting up the build environment for BasicATLAS."

    # Create or update the build environment
    conda_dir="$(get_conda_dir)"
    ensure_conda_env "${conda_dir}" "${ATLAS_BUILD_ENV}" \
        "$(get_env_dir "${ATLAS_BUILD_ENV_DIR}")" "conda.txt"

    # Activate build environment
    activate_conda_env "$(get_conda_dir)" "${ATLAS_BUILD_ENV}"

    # Remove an interrupted clone with --force, so that it is cloned again.
    # The data files are downloaded after the clone, so an interrupted clone has none.
    check_module_dir "BasicATLAS"

    # The scripts are patched in place. Undo the patch before updating the
    # repository so that git can check out or reset the files.
    if [[ -d "BasicATLAS" && $GAPIPE_UPGRADE -eq 1 ]]; then
        log_info "Reverting the patched BasicATLAS scripts before the upgrade."
        run_cmd "git -C BasicATLAS checkout -- download.com compile.com"
    fi

    # Clone or update the git repository. The clone is partial so that the restart grid
    # in git (restarts/restarts.h5) is not even downloaded when it is excluded.
    if [[ ! -d "BasicATLAS" ]]; then
        git_clone_basicatlas
    else
        run_cmd "pushd BasicATLAS > /dev/null"
        configure_basicatlas_restarts
        run_cmd "popd > /dev/null"
        install_module_source "BasicATLAS" "${BASICATLAS_GITHUB}" "${BASICATLAS_GIT_TAG}"
    fi

    run_cmd "pushd BasicATLAS > /dev/null"

    # Patch the download and compile scripts to make the line lists optional
    patch_basicatlas

    # Download the restart grid first, then the download script does not ask for it
    if [[ $GAPIPE_BASICATLAS_RESTARTS -eq 1 ]]; then
        download_basicatlas_restarts
    else
        log_info "Skipping the BasicATLAS restart grids, --basic-atlas-restarts is not set."
    fi

    # Download the source code and the data files. The line lists are downloaded
    # only when BASICATLAS_LINELISTS is 1. The download script asks about the restart
    # grid if it is missing, simulate typing 'n' to continue without it.
    export BASICATLAS_LINELISTS="${GAPIPE_BASICATLAS_LINELISTS}"
    if [[ $GAPIPE_BASICATLAS_LINELISTS -eq 1 ]]; then
        log_info "Downloading BasicATLAS source code, data files and line lists. This will take a while."
    else
        log_info "Downloading BasicATLAS source code and data files, without the line lists."
    fi
    run_cmd "source download.com <<< 'n'" "basicatlas_download.log"

    # Build the fortran code, unless already built
    if is_basicatlas_built && [[ $GAPIPE_UPGRADE -eq 0 && $GAPIPE_FORCE -eq 0 ]]; then
        log_info "BasicATLAS is already built, skipping. Use --upgrade or --force to rebuild it."
    else
        if [[ $GAPIPE_BASICATLAS_LINELISTS -eq 1 ]]; then
            log_info "Building BasicATLAS and processing the line lists. This will take a while."
        else
            log_info "Building BasicATLAS without processing the line lists."
        fi
        run_cmd "compile_basicatlas_static" "basicatlas_compile.log"
    fi

    # Verify the BasicATLAS executables. test.py is not used because it always
    # exits with status 0 and it also checks the line lists.
    check_basicatlas_build

    run_cmd "popd > /dev/null"

    deactivate_conda_env
}

function git_clone_basicatlas() {
    # Clone BasicATLAS as a partial clone without checkout, configure the sparse checkout
    # that excludes the restart grid, if requested, then check out the tag.
    # Assume in the src directory

    url="git@github.com:${BASICATLAS_GITHUB}.git"

    log_info "Cloning repository ${BASICATLAS_GITHUB} from ${url} into BasicATLAS."
    run_cmd \
        "git clone --filter=blob:none --no-checkout \"${url}\" BasicATLAS" \
        "git_clone_BasicATLAS.log"

    run_cmd "pushd BasicATLAS > /dev/null"
    run_cmd "git config pull.ff only"
    configure_basicatlas_restarts
    git_checkout "${BASICATLAS_GIT_TAG}"
    run_cmd "popd > /dev/null"

    log_info "Finished installing BasicATLAS."
}

function configure_basicatlas_restarts() {
    # Exclude restarts/restarts.h5 from the BasicATLAS checkout with a sparse checkout,
    # or include it, depending on --basic-atlas-restarts. In a partial clone, the file
    # is only downloaded when it is included. The working tree is updated only when the
    # setting changes, i.e. in an existing checkout.
    # Assume in the BasicATLAS directory

    sparse_file="$(git rev-parse --git-dir)/info/sparse-checkout"
    is_sparse="$(git config --get core.sparseCheckout || true)"
    has_head=0
    git rev-parse --verify --quiet HEAD > /dev/null && [[ -f "download.com" ]] && has_head=1

    if [[ $GAPIPE_BASICATLAS_RESTARTS -eq 0 && "${is_sparse}" != "true" ]]; then
        log_info "Excluding the restart grid restarts/restarts.h5 from the BasicATLAS checkout."
        run_cmd "mkdir -p \"$(dirname "${sparse_file}")\""
        printf '/*\n!/restarts/restarts.h5\n' > "${sparse_file}"
        run_cmd "git config core.sparseCheckout true"
        if [[ $has_head -eq 1 ]]; then
            run_cmd "git read-tree -mu HEAD"
        fi
    elif [[ $GAPIPE_BASICATLAS_RESTARTS -eq 1 && "${is_sparse}" == "true" ]]; then
        log_info "Including the restart grid restarts/restarts.h5 in the BasicATLAS checkout."
        printf '/*\n' > "${sparse_file}"
        if [[ $has_head -eq 1 ]]; then
            run_cmd "git read-tree -mu HEAD"
        fi
        run_cmd "git config core.sparseCheckout false"
    fi
}

function get_basicatlas_executables() {
    # Return the executables built by the BasicATLAS compile script

    echo "atlas9mem dfsortp dfsynthe kappa9 kapreadts separatedf xnfdf"
    echo "rgfalllinesnew rmolecasc spectrv synthe xnfpelsyn rh2ofast rpredict synbeg"

    # The line list repacking executables are built only with the line lists
    if [[ $GAPIPE_BASICATLAS_LINELISTS -eq 1 ]]; then
        echo "repackdi repacklow repackhi repacktio repackh2o repacknlte"
    fi
}

function is_basicatlas_built() {
    # Check if all BasicATLAS executables exist
    # Assume in the BasicATLAS directory

    for exe in $(get_basicatlas_executables); do
        if [[ ! -x "bin/${exe}.exe" ]]; then
            return 1
        fi
    done
    return 0
}

function patch_basicatlas() {
    # Patch the BasicATLAS download and compile scripts in place, unless already patched
    # Assume in the BasicATLAS directory

    patch_file="$(join_path "$(get_env_dir "${ATLAS_BUILD_ENV_DIR}")" "${BASICATLAS_PATCH}")"

    # Use git apply because patch is not always installed. If the patch can be
    # reversed, it is already applied.
    if git apply -p1 -R --check "${patch_file}" > /dev/null 2>&1; then
        log_info "BasicATLAS scripts are already patched."
    else
        # Restore the original scripts first, in case an earlier version of the
        # patch was applied. Only the installer changes these files.
        log_info "Patching BasicATLAS download and compile scripts."
        run_cmd "git checkout -- download.com compile.com" "basicatlas_patch.log"
        run_cmd "git apply -p1 --verbose \"${patch_file}\"" "basicatlas_patch.log"
    fi
}

function download_basicatlas_restarts() {
    # Download the BasicATLAS restart grid restarts/light.h5 from Google Drive
    # Assume in the BasicATLAS directory with the build environment activated

    target="./restarts/light.h5"

    if [[ -f "${target}" ]]; then
        log_info "BasicATLAS restart grid ${target} already exists, skipping download."
        return 0
    fi

    # Download into a temporary file so that an interrupted download is not mistaken
    # for the restart grid when the installer is run again
    log_info "Downloading BasicATLAS restart grid from Google Drive."
    run_cmd "rm -f \"${target}.part\""
    run_cmd \
        "python \"${SCRIPT_DIR}/download_google_drive.py\" \"${BASICATLAS_RESTARTS_GDRIVE_ID}\" light.h5.part ./restarts" \
        "basicatlas_download.log"

    # Google Drive returns an HTML page instead of the file when the download fails
    if [[ "$(head -c 4 "${target}.part" | tail -c 3)" != "HDF" ]]; then
        log_error "The downloaded restart grid ${target}.part is not an HDF5 file."
        exit 1
    fi
    run_cmd "mv \"${target}.part\" \"${target}\""
}

function compile_basicatlas_static() {
    # Run the BasicATLAS compile script with the Intel and GNU runtime libraries
    # linked statically, so that the executables run outside of the build environment.
    # Assume in the BasicATLAS directory with the build environment activated.
    # Called by run_cmd in a subshell, the functions don't leak into the installer.

    function ifx() {
        command ifx -static-intel "$@"
    }

    function gfortran() {
        command gfortran -static-libgfortran -static-libgcc -static-libquadmath "$@"
    }

    source compile.com
}

function check_basicatlas_build() {
    # Verify that the BasicATLAS executables exist and depend on system libraries only
    # Assume in the BasicATLAS directory

    failed=0
    for exe in $(get_basicatlas_executables); do
        exe_file="bin/${exe}.exe"
        if [[ ! -x "${exe_file}" ]]; then
            log_error "BasicATLAS executable ${exe_file} is missing."
            failed=1
        elif command -v ldd &> /dev/null && env -i "$(command -v ldd)" "${exe_file}" | grep -q "not found"; then
            log_error "BasicATLAS executable ${exe_file} depends on libraries not available outside the build environment."
            failed=1
        fi
    done

    if [[ $failed -eq 1 ]]; then
        log_error "BasicATLAS build failed, see $(join_path "${INSTALL_LOG_DIR}" "basicatlas_compile.log")."
        exit 1
    fi

    log_info "BasicATLAS executables verified."
}

function install_chemfit_conda() {
    echo "Installing chemfit as a conda package is not implemented yet." >/dev/stderr
    exit -2
}

function install_chemfit_eups() {
    echo "Installing chemfit as an EUPS package is not implemented yet." >/dev/stderr
    exit -2
}

function install_chemfit_source() {
    # Install ChemFit from source
    # Assume already in the src directory

    # Clone or update the git repository
    install_module_source "ga_chemfit" "${CHEMFIT_GITHUB}" "${CHEMFIT_GIT_TAG}"

    run_cmd "pushd ga_chemfit > /dev/null"

    # Create local settings files
    run_cmd "mkdir -p ./settings/local"
    run_cmd "echo \"settings = dict(grid_filename=None)\"> ./settings/local/gridfit.py"
    
    run_cmd "mkdir -p ./settings/local"
    run_cmd "echo \"settings = dict(scratch=None)\"> ./settings/local/localfit.py"

    run_cmd "popd > /dev/null"
}

function install_gapipe_conda() {
    echo "Installing gapipe as a conda package is not implemented yet." >/dev/stderr
    exit -2
}

function install_gapipe_eups() {
    echo "Installing gapipe as an EUPS package is not implemented yet." >/dev/stderr
    exit -2
}

function generate_gapipe_env_file() {
    # Generate the gapipe environment config file

    conda_dir=$(get_conda_dir)

    # Development modules added to PYTHONPATH, BasicATLAS and kurucz-torch only if installed
    modules="datamodel:${GAPIPE_ROOT}/src/datamodel:python
ga_common:${GAPIPE_ROOT}/src/ga_common:python
ga_pfsspec:${GAPIPE_ROOT}/src/ga_pfsspec:python
ga_chemfit:${GAPIPE_ROOT}/src/ga_chemfit:python"
    if [[ $GAPIPE_BASICATLAS -eq 1 ]]; then
        modules="${modules}
BasicATLAS:${GAPIPE_ROOT}/src/BasicATLAS:."
    fi
    if [[ $GAPIPE_KURUCZ_TORCH -eq 1 ]]; then
        modules="${modules}
kurucz-torch:${GAPIPE_ROOT}/src/kurucz-torch:python"
    fi
    modules="${modules}
gapipe:${GAPIPE_ROOT}/src/ga_pipeline:python
gapipe-test:${GAPIPE_ROOT}/src/ga_pipeline:tests"

    # kurucz-torch settings, if installed
    if [[ $GAPIPE_KURUCZ_TORCH -eq 1 ]]; then
        kurucz_settings="# kurucz-torch installation and its conda environment
export KURUCZ_ROOT=\"${GAPIPE_ROOT}/src/kurucz-torch\"
export KURUCZ_CONDA_DIR=\"${conda_dir}\"
export KURUCZ_CONDA_ENV=\"${KURUCZ_CONDA_ENV}\"

# Previous names of the variables above, still used by bin/init
export KURUCZ_CONDAPATH=\"\${KURUCZ_CONDA_DIR}\"
export KURUCZ_CONDAENV=\"\${KURUCZ_CONDA_ENV}\""
    else
        kurucz_settings="# kurucz-torch is not installed"
    fi

    cat > ./configs/envs/default <<EOF
#!/bin/bash

# This shell script is generated by the gapipe installer.
# It is sourced by the init script to set up the environment variables for gapipe.
# You can modify this file to change the default values of the environment variables.

# Directories of the GAPIPE installation
export GAPIPE_ROOT="${GAPIPE_ROOT}"
export GAPIPE_CONDAPATH="${conda_dir}"
export GAPIPE_CONDAENV="${GAPIPE_CONDA_ENV}"

# Use these settings to enable Butler for data lookup
export GAPIPE_LSST="${GAPIPE_LSST}"
export GAPIPE_USE_BUTLER="${GAPIPE_LSST}"

# Uncomment this if you don't want to use Butler
# export GAPIPE_USE_BUTLER="0"

# Uncomment these if you don't want to use the LSST stack
# export GAPIPE_LSST="0"
# export GAPIPE_CONDAPATH="~/miniconda"
# export GAPIPE_CONDAENV="gapipe"

# Data root directory, this can be used in the config files
# to make them portable across different machines with different
# directory structures.
export GAPIPE_DATAROOT="$GAPIPE_DATAROOT"

# Data directories for temporary data (work) and final output (out)
# You can change these to point to scratch or other fast storage when
# running on a cluster.
export GAPIPE_WORKDIR="$GAPIPE_ROOT/work"
export GAPIPE_OUTDIR="$GAPIPE_ROOT/out"

# Full path to the observation logs
# For the SSP, use the git repo https://github.com/Subaru-PFS/spt_ssp_observation
export GAPIPE_OBSLOGDIR="$GAPIPE_OBSLOGDIR"

# To include the targeting data in the final catalog, such as fluxes and magnitudes,
# you need to specify the location of the targeting data. This is only relevant
# for field prepared with the GA version of Netflow.
export GAPIPE_TARGETINGDIR="$GAPIPE_TARGETINGDIR"

# The remaining configuration variables are for a specific GA pipeline run
# You tipically want to override these before executing the pipeline
# When using the batch script, use the common.sh config file to define these
# instead of setting them here in the global environment
export GAPIPE_DATADIR="${GAPIPE_DATADIR}"
export GAPIPE_RUNDIR="$GAPIPE_RUNDIR"
export GAPIPE_RUN="$GAPIPE_RUN"
export GAPIPE_CONFIGRUNDIR="$GAPIPE_CONFIGRUNDIR"
export GAPIPE_CONFIGRUN="$GAPIPE_CONFIGRUN"
export GAPIPE_GARUNDIR="$GAPIPE_GARUNDIR"
export GAPIPE_GARUN="$GAPIPE_GARUN"
export BUTLER_CONFIGDIR="${BUTLER_CONFIGDIR}"
export BUTLER_COLLECTIONS="${BUTLER_COLLECTIONS}"

# --------------------------------------------------------
# The remaining configuration variables are for developers

# pfsspec library settings

export PFSSPEC_ROOT="${GAPIPE_ROOT}/src/ga_pfsspec"
export PFSSPEC_DATA="${GAPIPE_ROOT}/data/pfsspec"

# Define dependencies that are not installed as modules (conda or eups)
# but should be added to PYTHONPATH. Also define dependencies that are to be
# loaded from "source".
# The format is <module_name>:<path_to_source>:<rel_path_to_module> where
# * <module_name> is the name of the module to be imported in python
# * <path_to_source> is the path to the root of the source code of the module
# * <rel_path_to_module> is the relative path to the module from the root of the source code,
#   i.e. the path to be added to PYTHONPATH, typically 'python' or 'src/python'
# Specify multiple modules separated by new lines.
export GAPIPE_MODULES="${modules}"

${kurucz_settings}

# Define the debug port for remote debugging with vscode.
export GAPIPE_DEBUGPORT=""

# Add extra modules to PYTHONPATH
export PYTHONPATH=""
EOF
}

function install_gapipe_source() {
    # Install the GAPIPE source code and generate the default environment file
    # Assume already in the src directory

    log_info "Installing and configuring gapipe."

    # Remove an interrupted clone with --force, so that it is cloned again
    check_module_dir "ga_pipeline"

    local cloned=0
    if [[ ! -d "ga_pipeline" ]]; then
        cloned=1
        git_clone "${GAPIPE_GITHUB}" ga_pipeline 1

        run_cmd "pushd ga_pipeline > /dev/null"
        git_checkout "${GAPIPE_GIT_TAG}"

        # Generate the default gapipe environment
        generate_gapipe_env_file

        # Initialize the gapipe environment in a new shell in order to generate the symlinks
        run_cmd "bash -c \"source ./bin/init\"" "init_gapipe.log"

        run_cmd "popd > /dev/null"
        log_info "Finished installing gapipe."
    elif [[ -d "ga_pipeline" && $GAPIPE_UPGRADE -eq 1 ]]; then
        log_info "gapipe repository already exists, but --upgrade option is set. Proceeding with upgrade."

        run_cmd "pushd ga_pipeline > /dev/null"
        git_checkout_or_update "${GAPIPE_GIT_TAG}"

        run_cmd "popd > /dev/null"
        log_info "Finished upgrading gapipe."
    else
        log_info "ga_pipeline repository already exists. Skipping cloning."
    fi

    # With --force, complete the installation of an existing repository, which
    # might have been interrupted after cloning: generate the environment file
    # if it is missing, run the init script again.
    if [[ -d "ga_pipeline" && $GAPIPE_FORCE -eq 1 && $cloned -eq 0 ]]; then
        log_info "Completing the gapipe installation, --force is set."
        run_cmd "pushd ga_pipeline > /dev/null"

        if [[ ! -f "./configs/envs/default" ]]; then
            generate_gapipe_env_file
        else
            log_info "gapipe environment file configs/envs/default already exists, keeping it."
        fi

        run_cmd "bash -c \"source ./bin/init\"" "init_gapipe.log"

        run_cmd "popd > /dev/null"
    fi

    # Generate the settings of the kurucz-torch spectrum service, unless they exist
    if [[ $GAPIPE_KURUCZ_TORCH -eq 1 ]]; then
        run_cmd "pushd ga_pipeline > /dev/null"
        generate_kurucz_torch_configs
        run_cmd "popd > /dev/null"
    fi
}

function init_gapipe_source() {
    # Install the activation scripts of the GAPIPE source installation into its conda environment

    install_conda_env_hooks "${GAPIPE_CONDA_DIR}" "${GAPIPE_CONDA_ENV}" \
        "$(get_env_dir "${GAPIPE_ENV_DIR}")"
}

function install_kurucz_torch_source() {
    # Install kurucz-torch from source together with its conda environment
    # Assume already in the src directory. kurucz-torch is cloned next to BasicATLAS
    # because its tests and example settings look for ../BasicATLAS.

    log_info "Installing and configuring kurucz-torch."

    # Create or update the conda environment. The pinned torch and CUDA versions
    # support the V100, the latest versions are for newer hardware (untested).
    if [[ $KURUCZ_TORCH_LATEST -eq 1 ]]; then
        log_warning "Installing the latest torch and CUDA versions for kurucz-torch, this is untested."
        kurucz_spec="conda-latest.txt"
    else
        kurucz_spec="conda.txt"
    fi

    # conda installs the CUDA builds of pytorch only where it detects a CUDA driver
    # (the __cuda virtual package), which fails on machines without a GPU, e.g. login
    # nodes, and when the detection itself fails. Give conda the CUDA version instead.
    # Whether the driver can run it is checked when torch starts, not by the solver.
    # A CONDA_OVERRIDE_CUDA set by the user is kept.
    local set_cuda_override=0
    if [[ -z "${CONDA_OVERRIDE_CUDA+x}" ]]; then
        set_cuda_override=1
        log_info "Solving the kurucz-torch environment for CUDA ${KURUCZ_CUDA_VERSION} (CONDA_OVERRIDE_CUDA)."
        export CONDA_OVERRIDE_CUDA="${KURUCZ_CUDA_VERSION}"
    else
        log_info "Solving the kurucz-torch environment with CONDA_OVERRIDE_CUDA=${CONDA_OVERRIDE_CUDA} set by the user."
    fi

    ensure_conda_env "$(get_conda_dir)" "${KURUCZ_CONDA_ENV}" \
        "$(get_env_dir "${KURUCZ_ENV_DIR}")" "${kurucz_spec}"

    if [[ $set_cuda_override -eq 1 ]]; then
        unset CONDA_OVERRIDE_CUDA
    fi

    # Clone or update the git repository
    install_module_source "kurucz-torch" "${KURUCZ_TORCH_GITHUB}" "${KURUCZ_TORCH_GIT_TAG}"

    # Generate the environment file sourced by the init script of kurucz-torch
    if [[ ! -f "kurucz-torch/config/envs/default" ]]; then
        generate_kurucz_torch_env_file
    else
        log_info "kurucz-torch environment file config/envs/default already exists, skipping."
    fi

    # Source the init script from the repository root in a new shell to activate the
    # environment once and configure the git filters of the repository
    log_info "Initializing the kurucz-torch environment."
    run_cmd "pushd kurucz-torch > /dev/null"
    run_cmd "bash -c \"source ./bin/init\"" "init_kurucz_torch.log"
    run_cmd "popd > /dev/null"
}

function generate_kurucz_torch_env_file() {
    # Generate the default environment file of kurucz-torch
    # Assume in the src directory

    log_info "Generating kurucz-torch environment file config/envs/default."
    run_cmd "mkdir -p kurucz-torch/config/envs"

    cat > ./kurucz-torch/config/envs/default <<EOF
KURUCZ_CONDA_DIR="$(get_conda_dir)"
KURUCZ_CONDA_ENV="${KURUCZ_CONDA_ENV}"
EOF
}

function render_template() {
    # Write a template with the @NAME@ placeholders replaced by the installer settings

    template="$1"
    target="$2"

    sed \
        -e "s|@KURUCZ_SERVICE_TOKEN@|${KURUCZ_SERVICE_TOKEN}|g" \
        -e "s|@KURUCZ_LINE_LIST@|${KURUCZ_LINE_LIST}|g" \
        -e "s|@KURUCZ_ATMOSPHERE_GRID@|${KURUCZ_ATMOSPHERE_GRID}|g" \
        "${template}" > "${target}"
}

function generate_kurucz_torch_configs() {
    # Generate the settings of the kurucz-torch spectrum service of gapipe from the
    # templates under setup/envs/kurucz-torch/templates
    # Assume in the ga_pipeline directory

    config_dir="./configs/kurucz-torch/default"
    template_dir="$(join_path "$(get_env_dir "${KURUCZ_ENV_DIR}")" "templates")"

    if [[ -d "${config_dir}" ]]; then
        log_info "kurucz-torch service settings ${config_dir} already exist, skipping."
        return 0
    fi

    log_info "Generating kurucz-torch service settings in ${config_dir}."
    run_cmd "mkdir -p \"${config_dir}\""
    for template in "${template_dir}"/*.yaml; do
        render_template "${template}" "${config_dir}/$(basename "${template}")"
    done
}

################################################################################

set -e

print_header
parse_args "$@"

# Defaults that depend on the installation directory or the machine
if [[ -z "${KURUCZ_LINE_LIST}" ]]; then
    KURUCZ_LINE_LIST="${GAPIPE_ROOT}/data/kurucz-torch/linelist.h5"
fi
if [[ -z "${KURUCZ_ATMOSPHERE_GRID}" ]]; then
    KURUCZ_ATMOSPHERE_GRID="${GAPIPE_ROOT}/data/kurucz-torch/restarts/light.h5"
fi
if [[ -z "${KURUCZ_SERVICE_TOKEN}" ]]; then
    KURUCZ_SERVICE_TOKEN="gapipe-$(hostname -s)"
fi

# Check if the installation directory exists and create if not
if [[ -d "${GAPIPE_ROOT}" ]]; then
    if [[ $GAPIPE_UPGRADE -eq 0 && $GAPIPE_FORCE -eq 1 ]]; then
        log_warning "Installation directory ${GAPIPE_ROOT} already exists, but --force option is set. Proceeding with installation."
    elif [[ $GAPIPE_UPGRADE -eq 1 ]]; then
        log_info "Installation directory ${GAPIPE_ROOT} already exists, proceeding with upgrade."
    else
        log_error "Installation directory ${GAPIPE_ROOT} already exists. Use --force to overwrite."
        exit 1
    fi
else
    if [[ $GAPIPE_UPGRADE -eq 1 ]]; then
        log_error "Installation directory ${GAPIPE_ROOT} does not exist, cannot upgrade."
        exit 1
    else
        log_info "Creating gapipe directory ${GAPIPE_ROOT}."
        run_cmd "mkdir -p \"${GAPIPE_ROOT}\""
    fi
fi

init_logging
print_args

# Get the path of the currently executing script
if [[ -n $_Dbg_script_file ]]; then
    # If running under a debugger, use the script file from the debug context
    SCRIPT_DIR="$(dirname "$(realpath "$_Dbg_script_file")")"
else
    # Otherwise, use the script file from the current context
    SCRIPT_DIR="$(dirname "$(realpath "$0")")"
fi
log_info "Install script directory is ${SCRIPT_DIR}"

# Make sure no other python installations interfere with the installation
run_cmd "unset PYTHONPATH"
run_cmd "unset CONDA_DEFAULT_ENV CONDA_EXE CONDA_PREFIX CONDA_PROMPT_MODIFIER CONDA_PYTHON_EXE CONDA_SHLVL"

# Some other setting
NUMTHREADS=$(($(nproc) / 2))
if [[ $NUMTHREADS -lt 1 ]]; then
    NUMTHREADS=1
fi
export OMP_NUM_THREADS=1
export PYTHONHTTPSVERIFY=0                      # Disable SSL verification for Python HTTPS requests

# Ensure some fundamental unix commands are available
ensure_command "curl"
ensure_command "git"
ensure_command "tar"
if [[ $GAPIPE_BASICATLAS -eq 1 ]]; then
    ensure_command "gzip"
fi

# Check if github access is configured, if required
if [[ "$GAPIPE_PACKAGE" == "SOURCE" ]]; then
    # Make sure ssh to github is available
    ensure_github_ssh
fi

# Create subdirectories for the installation
run_cmd "pushd \"$(realpath "${GAPIPE_ROOT}")\" > /dev/null"
run_cmd "mkdir -p ./bin"
run_cmd "mkdir -p ./data"

# If installing on the LSST stack, run the LSST installation, otherwise
# run the Anaconda installation
if [[ $GAPIPE_LSST -eq 1 ]]; then
    # Install the LSST stack

    # Check if the LSST stack is already installed
    lsst_dir=$(get_lsst_dir)
    lsst_conda_dir=$(get_lsst_conda_dir)
    lsst_conda_env=$(get_lsst_conda_env)
    lsst_version=$(get_lsst_version)

    log_info "LSST installation directory is set to ${lsst_dir}, conda directory is set to ${lsst_conda_dir}, and conda environment is set to ${lsst_conda_env}."
    
    # Remove an interrupted Miniforge installation with --force
    check_conda_dir "${lsst_conda_dir}"

    # An incomplete stack, e.g. from an interrupted installation, is completed by
    # running lsstinstall again: the patched lsstinstall reuses conda, creates the
    # environment again if its creation was interrupted, and installs what is missing.
    # With --force, lsstinstall always runs again.
    if is_lsst_installed "${lsst_dir}" "${lsst_conda_dir}" "${lsst_conda_env}" && [[ $GAPIPE_FORCE -eq 0 ]]; then
        if [[ $GAPIPE_UPGRADE -eq 1 ]]; then
            log_info "LSST stack already installed, but --upgrade option is set. Proceeding with upgrade."
            upgrade_lsst "${lsst_dir}" "${lsst_conda_dir}" "${lsst_conda_env}" "${lsst_version}"
        else
            log_info "LSST stack already installed, skipping task."
        fi
    else
        if [[ -d "${lsst_dir}" && $GAPIPE_FORCE -eq 1 ]]; then
            log_info "LSST stack found, but --force option is set. Running the LSST installation again to complete it."
        elif [[ -d "${lsst_dir}" ]]; then
            log_warning "LSST stack in ${lsst_dir} is incomplete. Running the LSST installation again to complete it."
        else
            log_info "LSST stack not found, installing LSST stack version ${lsst_version}."
        fi
        install_lsst "${lsst_dir}" "${lsst_conda_dir}" "${lsst_conda_env}" "${lsst_version}"
    fi

    # Override the conda directory and environment name
    GAPIPE_CONDA_DIR="$(get_lsst_conda_dir)"
    GAPIPE_CONDA_ENV="$(get_lsst_conda_env)"

    # Install additional conda and pip packages required by gapipe into the LSST
    # environment. This is done without activating the environment because its
    # activation scripts (EUPS) interfere with conda and pip.
    log_info "Installing additional conda packages for gapipe."
    ensure_conda_env "${GAPIPE_CONDA_DIR}" "${GAPIPE_CONDA_ENV}" \
        "$(get_env_dir "${GAPIPE_ENV_DIR}")" "${LSST_CONDA_SPEC}" \
        always never

    # Activate the LSST conda environment for EUPS
    activate_lsst_conda_env "${GAPIPE_CONDA_DIR}" "${GAPIPE_CONDA_ENV}"

    # Install the LSST packages using EUPS
    install_lsst_eups_packages "${LSST_VERSION}" \
        "cp_pipe ctrl_bps ctrl_bps_parsl display_ds9 display_matplotlib display_astrowidgets"

    # Install additional PIPE2D dependencies
    install_pfs_eups_packages "${PFS_PIPE2D_VERSION}" \
        "afw"

    # Install PFS PIPE2D using EUPS
    install_pfs_eups_packages "${PFS_PIPE2D_VERSION}" \
        "pfs_pipe2d"

    deactivate_lsst_conda_env
else
    # Install a standard conda environment

    # Check if conda is installed and if not, download and execute installer silently
    conda_dir=$(get_conda_dir)
    check_conda_dir "${conda_dir}"
    if [[ -d "$conda_dir" && $GAPIPE_UPGRADE -eq 0 ]]; then
        log_info "Conda already installed, skipping task."
    elif [[ -d "$conda_dir" && $GAPIPE_UPGRADE -eq 1 ]]; then
        log_info "Conda already installed, but --upgrade option is set. Proceeding with upgrade."
        update_conda "${conda_dir}"
    else
        log_info "Conda not found, installing conda."
        install_conda "${conda_dir}"
    fi

    # Use the absolute path of the conda installation from now on
    GAPIPE_CONDA_DIR="$(get_conda_dir)"

    # Create the gapipe environment, or update it with --upgrade
    ensure_conda_env "${GAPIPE_CONDA_DIR}" "${GAPIPE_CONDA_ENV}" \
        "$(get_env_dir "${GAPIPE_ENV_DIR}")" "${GAPIPE_CONDA_SPEC}"
fi

# Activate the target environment
activate_conda_env "${GAPIPE_CONDA_DIR}" "${GAPIPE_CONDA_ENV}"

# Depending on the package mode, install the GAPIPE software stack
if [[ "$GAPIPE_PACKAGE" == "SOURCE" ]]; then
    log_info "Installing GAPIPE from source."

    run_cmd "mkdir -p \"${GAPIPE_ROOT}/src\""
    run_cmd "pushd \"${GAPIPE_ROOT}/src\" > /dev/null"

    # Clone and configure the repositories
    install_module_source "datamodel" "${DATAMODEL_GITHUB}" "${DATAMODEL_GIT_TAG}"
    install_module_source "ga_common" "${GACOMMON_GITHUB}" "${GACOMMON_GIT_TAG}"
    
    if [[ $GAPIPE_BASICATLAS -eq 1 ]]; then
        install_basicatlas_source
    else
        log_info "Skipping BasicATLAS, --no-basic-atlas is set."
    fi

    if [[ $GAPIPE_KURUCZ_TORCH -eq 1 ]]; then
        install_kurucz_torch_source
    else
        log_info "Skipping kurucz-torch, --no-kurucz-torch is set."
    fi

    install_chemfit_source
    install_pfsspec_source
    install_gapipe_source

    run_cmd "popd > /dev/null"

    # Configure the conda environment
    log_info "Generating activation scripts for conda environment ${GAPIPE_CONDA_ENV}."
    init_gapipe_source
else
    log_info "Installing from package."
    log_error "Package installation not implemented yet."
    exit 1
fi

# Create the remainder of the directory structure
run_cmd "mkdir -p \"${GAPIPE_ROOT}/data\""
run_cmd "mkdir -p \"${GAPIPE_ROOT}/data/pfsspec\""
if [[ $GAPIPE_KURUCZ_TORCH -eq 1 ]]; then
    run_cmd "mkdir -p \"${GAPIPE_ROOT}/data/kurucz-torch\""
fi
run_cmd "mkdir -p \"${GAPIPE_ROOT}/work\""
run_cmd "mkdir -p \"${GAPIPE_ROOT}/out\""

# TODO: Check if the installation was successful

run_cmd "popd > /dev/null"

if [[ $GAPIPE_UPGRADE -eq 1 ]]; then
    log_info "GAPIPE upgrade completed successfully."
else
    log_info "GAPIPE installation completed successfully."
fi

# Print the installation summary
print_summary