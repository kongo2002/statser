
# web client

Statser's web UI that is usually reachable at `http://localhost:8080/.statser/`
is written in [Elm][elm].


## Building

The project is a usual npm package built via [vite][vite] and managed
with [pnpm][pnpm].


### mise

Install all required JavaScript dependencies and build the project:

```
$ mise run client
```


### using pnpm

```
$ pnpm install
$ pnpm build
```


### development

`pnpm client` starts a dev server on port 3030 that proxies API requests to a
statser instance on `localhost:8080`.

Checks run by CI:

```
$ pnpm check-format
$ pnpm lint
$ pnpm test
```


[elm]: http://elm-lang.org/
[vite]: https://vite.dev
[pnpm]: https://pnpm.io/
