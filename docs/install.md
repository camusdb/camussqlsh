# Install

## Native binary

Each [release](https://github.com/camusdb/camussqlsh/releases/latest) has one archive for each
platform. Each archive has one native binary, `camus-cli`, that does not need .NET.

| Platform | Archive |
| --- | --- |
| Linux x64 | `camus-cli-<version>-linux-x64.tar.gz` |
| Linux ARM64 | `camus-cli-<version>-linux-arm64.tar.gz` |
| macOS on Apple silicon | `camus-cli-<version>-osx-arm64.tar.gz` |
| macOS on Intel | `camus-cli-<version>-osx-x64.tar.gz` |
| Windows x64 | `camus-cli-<version>-win-x64.zip` |
| Windows ARM64 | `camus-cli-<version>-win-arm64.zip` |

To install on Linux or macOS, download the archive for your platform. Then put `camus-cli` in a
folder on your `PATH`. This example installs version 0.20.4 on macOS on Apple silicon:

```shell
curl -fsSL https://github.com/camusdb/camussqlsh/releases/download/v0.20.4/camus-cli-0.20.4-osx-arm64.tar.gz | tar -xz
sudo mkdir -p /usr/local/bin
sudo mv camus-cli-0.20.4-osx-arm64/camus-cli /usr/local/bin/
camus-cli -v
```

For another platform, replace each `osx-arm64` with the platform part of the archive name in the
table, for example `linux-x64`. For another version, replace each `0.20.4` with that version.

To install on Windows, run these commands in PowerShell. They install version 0.20.4 for Windows x64
into `%LOCALAPPDATA%\Programs\camus-cli`, and add that folder to the `PATH` of your user. They do not
need an administrator.

```powershell
$ProgressPreference = 'SilentlyContinue'
Invoke-WebRequest https://github.com/camusdb/camussqlsh/releases/download/v0.20.4/camus-cli-0.20.4-win-x64.zip -OutFile camus-cli.zip -UseBasicParsing
Expand-Archive camus-cli.zip -DestinationPath . -Force
$dir = "$env:LOCALAPPDATA\Programs\camus-cli"
New-Item -ItemType Directory -Force $dir | Out-Null
Move-Item -Force camus-cli-0.20.4-win-x64\camus-cli.exe $dir
$path = [Environment]::GetEnvironmentVariable('Path', 'User')
if (($path -split ';') -notcontains $dir) { [Environment]::SetEnvironmentVariable('Path', "$path;$dir".TrimStart(';'), 'User') }
$env:Path += ";$dir"
camus-cli -v
```

For Windows ARM64, replace each `win-x64` with `win-arm64`. For another version, replace each
`0.20.4` with that version. The change to the `PATH` of your user applies to each new terminal. The
`$env:Path` line also adds the folder to the current terminal. The commands are for Windows
PowerShell 5.1 and PowerShell 7. The first line turns off the progress bar, because the progress bar
makes `Invoke-WebRequest` slow in Windows PowerShell 5.1.

- The Linux binaries need glibc 2.35 or later, for example Ubuntu 22.04 or Debian 12. They do not
  run on Alpine Linux, because Alpine uses musl and not glibc.
- The macOS binaries need macOS 14 or later.
- The x64 binaries need a processor with the x86-64-v2 instruction set (SSE4.2 and POPCNT). Processors
  made before about 2009 do not have it.
- The macOS binaries have no Apple Developer ID signature. If a web browser downloads the archive,
  macOS blocks the binary. Download the archive with `curl` as in the example. Or, after you extract
  the archive, run `xattr -d com.apple.quarantine camus-cli`.
- `SHA256SUMS` in each release has the SHA-256 checksum of each archive.

## .NET tool

With the .NET 10 or 11 SDK, you can also install the shell as a .NET tool. The package
has one build for .NET 10 and one build for .NET 11, and the SDK installs the build that fits.

```shell
dotnet tool install --global CamusDB.SqlSh     # or: dotnet tool update --global CamusDB.SqlSh
```
