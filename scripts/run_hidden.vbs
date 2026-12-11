Dim shell, cmd, rc, i, arg
Set shell = CreateObject("WScript.Shell")
cmd = ""
For i = 0 To WScript.Arguments.Length - 1
  arg = WScript.Arguments(i)
  If InStr(arg, " ") > 0 Or InStr(arg, """") > 0 Or arg = "" Then
    cmd = cmd & """" & Replace(arg, """", "\""") & """ "
  Else
    cmd = cmd & arg & " "
  End If
Next
rc = shell.Run(Trim(cmd), 0, True)
WScript.Quit rc
