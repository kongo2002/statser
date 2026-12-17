
# web client

Statser's web UI that is usually reachable at `http://localhost:8080/.statser/`
is written in [Elm][elm].


## Building

The project is a usual npm package built via [webpack][webpack] and managed
with [pnpm][pnpm].


### make

Just invoke `make` in the current (`elm-client`) directory to install all
required JavaScript dependencies and build the project:

```
$ make
```


### using pnpm

```
$ pnpm install
$ pnpm build
```


[elm]: http://elm-lang.org/
[webpack]: https://webpack.js.org
[pnpm]: https://pnpm.io/
