!f() {
  test "$1" = get || return 0
  path=
  while IFS= read -r line; do
    [ -z "$line" ] && break
    case $line in path=*) path=${line#path=} ;; esac
  done
  owner=$(printf '%s' "${path%%/*}" | tr '[:upper:]' '[:lower:]')
  answer=$(curl -sS -g --max-time 15 --path-as-is --noproxy '*' -w ' %{http_code}' "$TUMPEL_GITHUB_URL/$owner/token")
  case $answer in
    *' 200')
      printf 'username=x-access-token\npassword=%s\n' "${answer% 200}"
      return 0
      ;;
    *' 404') ;;
    *) echo quit=true ;;
  esac
  printf 'tumpel: no GitHub token for github.com/%s: %s\n' "$owner" "${answer% *}" >&2
  return 1
}; f
