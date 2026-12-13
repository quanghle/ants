reply=$(curl -q -fsS --noproxy '*' --max-time 15 --data-binary @- "$ANTS_CODEX_GATE") || reply=
case "$reply" in
allow) exit 0;;
deny:*) echo "${reply#deny:}" >&2;;
*) echo 'Cannot check the task trail gate.' >&2;;
esac
exit 2
