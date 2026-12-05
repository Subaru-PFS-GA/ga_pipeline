SOURCE_DIR="/work/datastore/"

DEST_HOST="dsailogin.arch.jhu.edu"
DEST_DIR="/scratch/aszalay1/dobos/pfs/ssp/ENG/2d/"

infile="$1"

# Read each line from $infile and copy the file to the destination
while IFS= read -r line; do
    # Construct the full source path
    source_path="${SOURCE_DIR}${line}"
    dest_path="${DEST_DIR}${line}"

    # Take the directory part of dest_path and create it on the destination host
    dest_dir=$(dirname "$dest_path")
    ssh "$DEST_HOST" "mkdir -p '$dest_dir'"

    # Use scp to copy the file to the destination
    scp "$source_path" "${DEST_HOST}:${dest_path}"
done < "$infile"