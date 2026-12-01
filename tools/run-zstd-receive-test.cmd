@echo off
setlocal
set "repo=%~dp0.."
set "deps=%repo%\vcpkg_installed\x64-windows-static-md\x64-windows-static-md"
set "work=%repo%\.local_docs\zstd-test-build"
for /f "usebackq delims=" %%i in (`"%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe" -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath`) do set "vs=%%i"
call "%vs%\VC\Auxiliary\Build\vcvars64.bat" || exit /b 2
if not exist "%work%" mkdir "%work%" || exit /b 2
pushd "%work%" || exit /b 2
cl /nologo /LD /MD /EHsc /Gy /O2 /DNDEBUG /DUNICODE /D_UNICODE /I"%deps%\include" "%repo%\tools\zstd-receive-test.cpp" "%repo%\urbackupcommon\CompressedPipeZstd.cpp" "%repo%\urbackupcommon\InternetServicePipe2.cpp" "%repo%\urbackupcommon\os_functions_win.cpp" "%repo%\stringtools.cpp" /link /OPT:REF /OUT:receiver-test.dll user32.lib ws2_32.lib "%deps%\lib\zstd.lib" || exit /b 2
copy /y "%repo%\x64\Release Service\Server.exe" "%work%\Server.exe" >nul || exit /b 2
powershell -NoProfile -Command "$p = Start-Process -FilePath .\Server.exe -ArgumentList '--cmdline --no-server --plugin receiver-test.dll' -WindowStyle Hidden -PassThru -RedirectStandardOutput host.out -RedirectStandardError host.err -ErrorAction Stop; $null = $p.Handle; if (-not $p.WaitForExit(10000)) { $p.Kill(); Write-Error 'Test host timed out'; exit 2 }; Get-Content host.out,host.err; if ($null -eq $p.ExitCode) { exit 2 }; exit $p.ExitCode"
exit /b %errorlevel%
