@echo off
setlocal
cd /d "%~dp0"
if not exist build mkdir build
if not exist dist mkdir dist
javac --release 17 -encoding UTF-8 -d build src\main\java\io\nidhogg\webhook\*.java
if errorlevel 1 exit /b 1
jar --create --file dist/app.jar --main-class io.nidhogg.webhook.Main -C build .
