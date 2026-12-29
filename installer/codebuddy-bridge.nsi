Unicode true
ManifestDPIAware true
!include "MUI2.nsh"

!ifndef APP_VERSION
  !define APP_VERSION "0.2.0"
!endif

!define APP_NAME "CodeBuddy Bridge"
!define APP_ID "CodeBuddyBridge"
!define TRAY_EXE "codebuddy-bridge-tray.exe"
!define BRIDGE_EXE "codebuddy-bridge.exe"
!define UNINST_KEY "Software\Microsoft\Windows\CurrentVersion\Uninstall\${APP_ID}"
!define AUTOSTART_KEY "Software\Microsoft\Windows\CurrentVersion\Run"
!define AUTOSTART_VALUE "CodeBuddyBridge"
!define ROOT "${__FILEDIR__}\.."

Name "${APP_NAME}"
Caption "${APP_NAME} 安装程序"
BrandingText "${APP_NAME} ${APP_VERSION}"
OutFile "${ROOT}\dist\CodeBuddyBridge-Setup-${APP_VERSION}.exe"
InstallDir "$LOCALAPPDATA\Programs\codebuddy-bridge"
InstallDirRegKey HKCU "${UNINST_KEY}" "InstallLocation"
RequestExecutionLevel user
Icon "${ROOT}\assets\codebuddy-bridge.ico"
UninstallIcon "${ROOT}\assets\codebuddy-bridge.ico"
SetCompressor /SOLID lzma
ShowInstDetails show
ShowUninstDetails show

VIProductVersion "${APP_VERSION}.0"
VIAddVersionKey /LANG=2052 "ProductName" "${APP_NAME}"
VIAddVersionKey /LANG=2052 "ProductVersion" "${APP_VERSION}"
VIAddVersionKey /LANG=2052 "FileDescription" "${APP_NAME} 安装程序"
VIAddVersionKey /LANG=2052 "FileVersion" "${APP_VERSION}.0"
VIAddVersionKey /LANG=2052 "LegalCopyright" "MIT License"

!define MUI_ICON "${ROOT}\assets\codebuddy-bridge.ico"
!define MUI_UNICON "${ROOT}\assets\codebuddy-bridge.ico"
!define MUI_ABORTWARNING
!define MUI_FINISHPAGE_RUN "$INSTDIR\${TRAY_EXE}"
!define MUI_FINISHPAGE_RUN_TEXT "启动 CodeBuddy Bridge（托盘图标）"
!define MUI_FINISHPAGE_TEXT "CodeBuddy Bridge 已安装到当前用户目录。$\r$\n$\r$\n安装包不包含 CodeBuddy CLI，请确保本机已安装并登录 CodeBuddy CLI。$\r$\n安装完成后可通过右下角托盘图标查看状态、打开配置和日志。"
!define MUI_FINISHPAGE_TEXT_LARGE

!insertmacro MUI_PAGE_WELCOME
!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_COMPONENTS
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_PAGE_FINISH

!insertmacro MUI_UNPAGE_CONFIRM
!insertmacro MUI_UNPAGE_INSTFILES

!insertmacro MUI_LANGUAGE "SimpChinese"

Function StopRunningInstances
  ; Stop an installed tray instance (its bridge child dies with the job object).
  nsExec::ExecToLog 'taskkill /F /IM ${TRAY_EXE}'
  Pop $0
  ; Stop any standalone/legacy bridge so the default port is free after upgrade.
  nsExec::ExecToLog 'taskkill /F /IM ${BRIDGE_EXE}'
  Pop $0
  ; Remove the legacy logon scheduled task used before the tray-based autostart.
  nsExec::ExecToLog 'schtasks /Delete /TN codebuddy-bridge /F'
  Pop $0
  Sleep 300
FunctionEnd

Section "CodeBuddy Bridge 主程序" SecMain
  SectionIn RO
  SetShellVarContext current
  Call StopRunningInstances
  SetOutPath "$INSTDIR"
  File "${ROOT}\target\release\${BRIDGE_EXE}"
  File "${ROOT}\target\release\${TRAY_EXE}"
  File "${ROOT}\assets\codebuddy-bridge.ico"

  ; Seed a default config without overwriting an existing one.
  SetOutPath "$LOCALAPPDATA\codebuddy-bridge"
  IfFileExists "$LOCALAPPDATA\codebuddy-bridge\codebuddy-bridge.toml" config_exists
    File "/oname=codebuddy-bridge.toml" "${ROOT}\config.example.toml"
config_exists:

  WriteUninstaller "$INSTDIR\uninst.exe"

  WriteRegStr HKCU "${UNINST_KEY}" "DisplayName" "${APP_NAME}"
  WriteRegStr HKCU "${UNINST_KEY}" "DisplayVersion" "${APP_VERSION}"
  WriteRegStr HKCU "${UNINST_KEY}" "Publisher" "codebuddy-bridge"
  WriteRegStr HKCU "${UNINST_KEY}" "DisplayIcon" "$INSTDIR\codebuddy-bridge.ico"
  WriteRegStr HKCU "${UNINST_KEY}" "InstallLocation" "$INSTDIR"
  WriteRegStr HKCU "${UNINST_KEY}" "UninstallString" '"$INSTDIR\uninst.exe"'
  WriteRegStr HKCU "${UNINST_KEY}" "QuietUninstallString" '"$INSTDIR\uninst.exe" /S'
  WriteRegDWORD HKCU "${UNINST_KEY}" "NoModify" 1
  WriteRegDWORD HKCU "${UNINST_KEY}" "NoRepair" 1
SectionEnd

Section "开机自启动（登录 Windows 后显示托盘图标）" SecAutostart
  SetShellVarContext current
  WriteRegStr HKCU "${AUTOSTART_KEY}" "${AUTOSTART_VALUE}" '"$INSTDIR\${TRAY_EXE}" --autostart'
SectionEnd

Section "创建开始菜单快捷方式" SecStartMenu
  SetShellVarContext current
  CreateDirectory "$SMPROGRAMS\CodeBuddy Bridge"
  CreateShortcut "$SMPROGRAMS\CodeBuddy Bridge\CodeBuddy Bridge.lnk" "$INSTDIR\${TRAY_EXE}" "" "$INSTDIR\codebuddy-bridge.ico" 0 SW_SHOWNORMAL "" "CodeBuddy Bridge 托盘服务"
  CreateShortcut "$SMPROGRAMS\CodeBuddy Bridge\卸载 CodeBuddy Bridge.lnk" "$INSTDIR\uninst.exe"
SectionEnd

Section /o "创建桌面快捷方式" SecDesktop
  SetShellVarContext current
  CreateShortcut "$DESKTOP\CodeBuddy Bridge.lnk" "$INSTDIR\${TRAY_EXE}" "" "$INSTDIR\codebuddy-bridge.ico" 0 SW_SHOWNORMAL "" "CodeBuddy Bridge 托盘服务"
SectionEnd

!insertmacro MUI_FUNCTION_DESCRIPTION_BEGIN
  !insertmacro MUI_DESCRIPTION_TEXT ${SecMain} "安装桥接服务与托盘管理器（安装包不含 CodeBuddy CLI）。"
  !insertmacro MUI_DESCRIPTION_TEXT ${SecAutostart} "写入当前用户 Run 键，登录后自动启动托盘图标。也可在托盘菜单中随时开关。"
  !insertmacro MUI_DESCRIPTION_TEXT ${SecStartMenu} "在开始菜单创建启动与卸载快捷方式。"
  !insertmacro MUI_DESCRIPTION_TEXT ${SecDesktop} "在桌面创建 CodeBuddy Bridge 快捷方式。"
!insertmacro MUI_FUNCTION_DESCRIPTION_END

Section "Uninstall"
  SetShellVarContext current
  nsExec::ExecToLog 'taskkill /F /IM ${TRAY_EXE}'
  Pop $0
  nsExec::ExecToLog 'taskkill /F /IM ${BRIDGE_EXE}'
  Pop $0
  nsExec::ExecToLog 'schtasks /Delete /TN codebuddy-bridge /F'
  Pop $0
  Sleep 200

  Delete "$INSTDIR\${BRIDGE_EXE}"
  Delete "$INSTDIR\${TRAY_EXE}"
  Delete "$INSTDIR\codebuddy-bridge.ico"
  Delete "$INSTDIR\uninst.exe"
  RMDir "$INSTDIR"

  Delete "$SMPROGRAMS\CodeBuddy Bridge\CodeBuddy Bridge.lnk"
  Delete "$SMPROGRAMS\CodeBuddy Bridge\卸载 CodeBuddy Bridge.lnk"
  RMDir "$SMPROGRAMS\CodeBuddy Bridge"
  Delete "$DESKTOP\CodeBuddy Bridge.lnk"

  DeleteRegValue HKCU "${AUTOSTART_KEY}" "${AUTOSTART_VALUE}"
  DeleteRegKey HKCU "${UNINST_KEY}"
SectionEnd
