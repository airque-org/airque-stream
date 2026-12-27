# Source before compose: `. deploy/out_dir.sh out`. The app containers do not run as root, so the
# mounted output directory must be theirs to write. A normal user: the container runs as that user.
# Root: the directory is handed to the image's own user (10001).
mkdir -p "$1"
if [ "$(id -u)" = 0 ]; then
  chown -R 10001:10001 "$1"
else
  export AIRQUE_UID="$(id -u)" AIRQUE_GID="$(id -g)"
fi
