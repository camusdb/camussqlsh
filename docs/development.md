# Development

The projects have two targets: `net10.0` and `net11.0`. To build them, install the .NET 11 SDK. To run
the `net10.0` tests, also install the .NET 10 runtime.

The `net11.0` build uses runtime async: the .NET runtime suspends and resumes the async methods, and
the compiler makes no state machine for them. `Directory.Build.props` turns it on. The `net10.0` build
does not use it. `TestRuntimeAsync` checks both builds. The native binaries come from the `net11.0`
target, so they use runtime async too.

```shell
# Build
dotnet build CamusDb.SqlSh/CamusDb.SqlSh.csproj

# Test the shell
dotnet test CamusDb.SqlSh.Tests/CamusDb.SqlSh.Tests.csproj

# Test the line editor
dotnet test Radline/RadLine.Tests/RadLine.Tests.csproj

# Run from source
dotnet run --project CamusDb.SqlSh/CamusDb.SqlSh.csproj -f net11.0 -- northwind

# Pack into CamusDb.SqlSh/nupkg/ and install the local package
dotnet pack CamusDb.SqlSh/CamusDb.SqlSh.csproj -c Release
dotnet tool update --global CamusDB.SqlSh --add-source ./CamusDb.SqlSh/nupkg
```

The workflow `.github/workflows/tests.yml` runs both test projects on each push to `main` and on
each pull request.

## Native AOT

The shell must stay compatible with Native AOT. The trim and AOT analyzers run in each build. IL2026
(a call that trimming can break) and IL3050 (a call that needs code made at run time) are build
errors. Another trim warning, such as IL2072, in the shell's own code also means that the AOT binary
can fail at run time.

The unit tests run under JIT, so they do not find these failures. To check an AOT binary, publish it
and run the smoke test. The smoke test needs the CamusDB server tool. It starts the server on free
ports, with its data in a temporary folder, and deletes the folder when each check passes.

```shell
dotnet publish CamusDb.SqlSh/CamusDb.SqlSh.csproj -c Release -f net11.0 -r osx-arm64 -p:PublishAot=true -p:PackAsTool=false -o out/osx-arm64
dotnet tool install CamusDB.Server --tool-path out/camusdb-server
python3 scripts/aot_smoke.py --cli out/osx-arm64/CamusDb.SqlSh --server out/camusdb-server/camusdb
```

The workflow `.github/workflows/native-aot.yml` does these steps for six platforms on each push to
`main` and on each pull request: linux-x64, linux-arm64, osx-arm64, osx-x64, win-x64 and win-arm64.
Native AOT does not compile for another operating system, so each platform builds on its own runner.
The workflow keeps each binary as an artifact for 14 days.

A release commit changes only `<Version>` in `CamusDb.SqlSh/CamusDb.SqlSh.csproj`, and the release
workflow builds and checks its tag. Thus a push to `main` skips the builds when only `<Version>`
changed since the last passed build of `main`. Changes to Markdown files and to `docs/` do not count.
The release commit then gets one build, not two. A failed or cancelled build is never the base of
this comparison, so its code always gets a build.

A new push to `main` does not cancel a running build of `main`. It waits until that build ends. A new
commit on a pull request cancels the older build of that pull request.

CamusDB.Server 0.19.0 has no RocksDB library for Windows ARM64, so the server does not start there.
The win-arm64 job runs the smoke test without `--server`. The test then runs only the checks that
need no server.

Spectre.Console turns its prompts off when it sees a CI variable such as `GITHUB_ACTIONS`, also in a
real terminal. The pty checks remove these variables from the shell's environment.

## Release

1. Change `<Version>` in `CamusDb.SqlSh/CamusDb.SqlSh.csproj`.
2. Commit the change on `main`.
3. Tag the commit with the version and a `v` before it: `git tag -a v0.19.2 -m "camus-cli 0.19.2"`.
4. Push the commit and the tag.

The workflow `.github/workflows/release.yml` starts when the tag arrives on GitHub. It does these
steps:

1. It checks that the tag and `<Version>` have the same version.
2. It calls the Native AOT workflow for the tag, so each binary passes the smoke test before the
   release gets it.
3. At the same time, it runs the unit tests for the tag and packs the .NET tool. It installs the
   `net10.0` build and the `net11.0` build from the package and runs `camus-cli -v` with each one.
4. It packs each binary with `LICENSE` and `README.md` into an archive (`scripts/package_release.py`).
   It also writes `SHA256SUMS` and the release notes.
5. It runs `camus-cli -v` from the Linux x64 archive.
6. It publishes the GitHub release.
7. It publishes the .NET tool package `CamusDB.SqlSh` on nuget.org.

A version on nuget.org cannot be deleted. It can only be unlisted. Thus the push to nuget.org is the
last step, and it starts only when all the other steps pass.

A tag with a suffix, such as `v0.20.0-beta.1`, makes a prerelease on GitHub and on nuget.org.
To make the release for a tag that is already on GitHub, start the workflow by hand:

```shell
gh workflow run release.yml -f tag=v0.19.2
```

On a manual start, the scripts come from the branch that starts the workflow. The binaries,
`LICENSE` and `README.md` come from the tag. If the release is already there, the workflow replaces
only its files. If the version is already on nuget.org, the push skips the package
(`--skip-duplicate`).

The macOS binaries have only the signature that the linker adds (an ad-hoc signature), not an Apple
Developer ID signature. The release notes tell users how to install them.

### NuGet trusted publishing

The `nuget` job uses trusted publishing. GitHub gives the job an OIDC token: a signed token that
tells nuget.org which repository and which workflow run the job. nuget.org exchanges the token for
an API key that is valid for one hour. The repository keeps no API key.

Do these steps one time:

1. Sign in to nuget.org with the account that owns `CamusDB.SqlSh`.
2. Click your user name, then click **Trusted Publishing**.
3. Add a policy with these values:
   - Repository Owner: `camusdb`
   - Repository: `camussqlsh`
   - Workflow File: `release.yml`
   - Environment: empty
   - Glob Patterns and Packages: `CamusDB.SqlSh`, so the policy applies to this package only
4. Add the repository secret `NUGET_USER` with the nuget.org user name of the policy. Use the
   profile name, not the email address. This step needs the admin role on the repository:

   ```shell
   gh secret set NUGET_USER --repo camusdb/camussqlsh
   ```

If the secret is not there, the `nuget` job stops with an error before the push. If you rename
`release.yml`, change the Workflow File of the policy too.
