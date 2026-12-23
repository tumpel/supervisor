!f() {
  test "$1" = get || return 0
  path=
  while IFS= read -r line; do
    [ -z "$line" ] && break
    case $line in path=*) path=${line#path=} ;; esac
  done
  owner=$(printf '%s' "${path%%/*}" | tr '[:upper:]' '[:lower:]')
  if [ -n "$TUMPEL_GITHUB_URL" ]; then
    answer=$(curl -sS -g --path-as-is --noproxy '*' -w ' %{http_code}' "$TUMPEL_GITHUB_URL/$owner/token")
    case $answer in
      *' 200')
        printf 'username=x-access-token\npassword=%s\n' "${answer% 200}"
        return 0
        ;;
    esac
    printf 'tumpel: no GitHub token for github.com/%s: %s\n' "$owner" "${answer% *}" >&2
    return 1
  fi
  for pair in $TUMPEL_GITHUB_TOKENS; do
    if [ "${pair%%=*}" = "$owner" ]; then
      printf 'username=x-access-token\npassword=%s\n' "${pair#*=}"
      return 0
    fi
  done
  echo "tumpel: no GitHub App installation of this tenant covers github.com/$owner; install the App on $owner, then send the turn again" >&2
  return 1
}; f
