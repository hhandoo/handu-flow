; Inno Setup 6 script: a per-user installer that never asks for administrator rights.
; iscc /DAppVersion=0.1.0 /DAppFolder=<built folder> /DOutFolder=<result folder> installer.iss

#ifndef AppVersion
  #error Pass /DAppVersion
#endif

[Setup]
AppId={{6B0E3C0B-6E0C-4B52-9B1C-2D5A5E1F7A44}
AppName=handu-flow configurator
AppVersion={#AppVersion}
AppPublisher=handu-flow
DefaultDirName={localappdata}\Programs\handu-flow configurator
DisableProgramGroupPage=yes
DisableDirPage=auto
PrivilegesRequired=lowest
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
LicenseFile=..\..\LICENSE
OutputDir={#OutFolder}
OutputBaseFilename=handu-flow-configurator-{#AppVersion}-setup
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
SetupIconFile=app.ico
UninstallDisplayIcon={app}\handu-flow-configurator.exe

[Tasks]
Name: desktopicon; Description: "{cm:CreateDesktopIcon}"; Flags: unchecked

; An update replaces the whole program folder; projects and backups are elsewhere.
[InstallDelete]
Type: filesandordirs; Name: "{app}\_internal"

[Files]
Source: "{#AppFolder}\*"; DestDir: "{app}"; Flags: recursesubdirs ignoreversion

[Icons]
Name: "{autoprograms}\handu-flow configurator"; Filename: "{app}\handu-flow-configurator.exe"
Name: "{autodesktop}\handu-flow configurator"; Filename: "{app}\handu-flow-configurator.exe"; Tasks: desktopicon

[Run]
Filename: "{app}\handu-flow-configurator.exe"; Description: "{cm:LaunchProgram,handu-flow configurator}"; Flags: nowait postinstall skipifsilent
