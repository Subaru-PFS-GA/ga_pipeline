SOURCE_DIR="/work/datastore/"

# DEST_HOST="dsailogin.arch.jhu.edu"
# DEST_DIR="/scratch/aszalay1/dobos/pfs/ssp/ENG/2d/"

DEST_HOST="volta04"
DEST_DIR="/datascope/subaru/data/datastore/"

infile="$1"

# Read each line from $infile and copy the file to the destination
while IFS= read -r line; do
    # Construct the full source path
    source_path="${SOURCE_DIR}${line}"
    dest_path="${DEST_DIR}${line}"

    # Take the directory part of dest_path and create it on the destination host
    dest_dir=$(dirname "$dest_path")
    ssh "$DEST_HOST" "mkdir -p '$dest_dir'"

    # Test if the destination file exists and if has the same size
    # Run an ssh command on the destination host to check if return its size
    # If the file doesn't exist, return 0
    dest_size=$(ssh "$DEST_HOST" "if [ -f '$dest_path' ]; then stat -L -c%s '$dest_path'; else echo 0; fi")
    source_size=$(stat -L -c%s "$source_path")

    # echo "Destination path: $dest_path"
    # echo "Destination size: $dest_size"
    # echo "Source path: $source_path"
    # echo "Source size: $source_size"

    if [ "$dest_size" -ne "$source_size" ]; then
        # Use scp to copy the file to the destination
        scp "$source_path" "${DEST_HOST}:${dest_path}"
    else
        echo "Skipping $source_path, destination file exists and has the same size."
    fi
done < "$infile"
