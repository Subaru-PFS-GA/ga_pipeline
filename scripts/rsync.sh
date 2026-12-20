SOURCE_DIR="/work/datastore/"

# DEST_HOST="dsailogin.arch.jhu.edu"
# DEST_DIR="/scratch/aszalay1/dobos/pfs/ssp/ENG/2d/"

DEST_HOST="volta04"
DEST_DIR="/datascope/subaru/data/datastore/"

infile="$1"

if [ -z "$infile" ] || [ ! -f "$infile" ]; then
    echo "Usage: $0 <file-list>"
    exit 1
fi

tmp_infile=$(mktemp)
trap 'rm -f "$tmp_infile"' EXIT

# rsync --files-from expects paths relative to SOURCE_DIR.
# Keep behavior compatible with the previous SOURCE_DIR+line path construction.
sed 's#^/##' "$infile" > "$tmp_infile"

rsync -a --size-only --files-from="$tmp_infile" \
    --info=progress2,skip2,name1 --out-format='%i %n%L' \
    "$SOURCE_DIR" "${DEST_HOST}:${DEST_DIR}"