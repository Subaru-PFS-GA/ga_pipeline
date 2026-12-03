SOURCE_DIR="/work/datastore/"

infile="$1"
outfile="$2"

# Read each line from $infile and add them to $outfile with the correct path
tar -cvzf "$outfile" -C "$SOURCE_DIR" -T "$infile"


# List the files in the archive to verify
# tar -tzf "$outfile"

# Extract the contents
# tar -xvzf "$outfile" -C /path/to/extract/