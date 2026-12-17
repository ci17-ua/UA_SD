<#
=========================================================================================================================
LANZA OPERARIOS (WM_FO) CON DOCKER, CADA UNO EN SU PROPIA TERMINAL ANCLADA A LA ENTRADA Y SALIDA DEL PROGRAMA
Equivale a abrir una terminal por operario y escribir en cada una:
    docker run -it --rm --name fo-op01 wm-fo <IP_kafka> <puerto_kafka> OP01

Se lanza desde esta carpeta (WM_FO). La direccion de Kafka se lee del fichero .env (KAFKA_HOST y KAFKA_PUERTO)
No compila nada: necesita la imagen wm-fo ya cargada (docker load -i wm-imagenes.tar)
EXTRA (seguridad de Kafka): si en esta carpeta esta secretos.env (WM_KAFKA_USUARIO y WM_KAFKA_CLAVE), cada operario entra a Kafka
con usuario y contrasena por SSL, confiando en ..\certificados\servidor.crt, igual que con el docker-compose.yml.
Sin el fichero, Kafka va sin seguridad como en la Release 1

USO
  powershell -ExecutionPolicy Bypass -File .\lanzar_operarios.ps1                        OP01..OP20 con menu
  powershell -ExecutionPolicy Bypass -File .\lanzar_operarios.ps1 -Hasta 15              OP01..OP15
  powershell -ExecutionPolicy Bypass -File .\lanzar_operarios.ps1 -Fichero               cada uno con peticiones\opXX.txt (sin menu)
  powershell -ExecutionPolicy Bypass -File .\lanzar_operarios.ps1 -Desde 21 -Hasta 21    uno nuevo (OP21) en otra terminal
  powershell -ExecutionPolicy Bypass -File .\lanzar_operarios.ps1 -Solo 5                OP05 en ESTA terminal (para relanzarlo)
  powershell -ExecutionPolicy Bypass -File .\lanzar_operarios.ps1 -Parar                 para todos los operarios (docker stop)
  Anadiendo -Simular a cualquiera de las anteriores, solo ensena las ordenes que ejecutaria, sin ejecutar nada

OTRAS OPCIONES
  -KafkaHost 1.2.3.4 -KafkaPuerto 9092   en vez de lo que diga el .env
  -Ventanas                              ventanas sueltas aunque este Windows Terminal (por defecto: pestanas de una ventana "operarios")
  -SinVigilante                          cerrar la terminal NO para el operario (por defecto si lo para, como una caida)
  -Pausa 1                               segundos entre una terminal y la siguiente

EN CADA TERMINAL
  Ctrl+C              el operario se cae (Ctrl+C en el programa)
  Cerrar la terminal  el operario se cae (cierre subito de la ventana)
  Ctrl+P y Ctrl+Q     suelta la terminal y el operario sigue en segundo plano (docker attach fo-opXX para volver)
=========================================================================================================================
#>
param(
    [int]$Desde = 1,
    [int]$Hasta = 20,
    [int]$Solo = 0,
    [switch]$Fichero,
    [switch]$Parar,
    [switch]$Ventanas,
    [switch]$SinVigilante,
    [switch]$Simular,
    [string]$KafkaHost = "",
    [string]$KafkaPuerto = "",
    [double]$Pausa = 1
)

$IMAGEN = "wm-fo"
$SCRIPT = Split-Path -Leaf $PSCommandPath
#EXTRA: USUARIO Y CONTRASENA DE KAFKA DE LOS OPERARIOS (NO ESTA EN GITHUB) Y CERTIFICADO DE LA NUBE EN EL QUE SE CONFIA
$SECRETOS = Join-Path $PSScriptRoot "secretos.env"
$CERTIFICADO = Join-Path (Split-Path $PSScriptRoot -Parent) "certificados\servidor.crt"

#========================================================================================================================
#AUXILIARES (IGUALES EN lanzar_estaciones.ps1)

#LEE UN FICHERO .env: LINEAS CLAVE=VALOR (LAS VACIAS Y LAS QUE EMPIEZAN POR # SE SALTAN)
function LeerEnv([string]$ruta){
    $valores = @{}
    if(Test-Path $ruta){
        foreach($linea in Get-Content -Path $ruta -Encoding UTF8){
            $l = $linea.Trim()
            if($l -eq "" -or $l.StartsWith("#")){ continue }
            $i = $l.IndexOf("=")
            if($i -gt 0){
                $valores[$l.Substring(0, $i).Trim()] = $l.Substring($i + 1).Trim().Trim('"')
            }
        }
    }
    return $valores
}

#UNA ORDEN COMO SE ESCRIBIRIA A MANO (ENTRE COMILLAS LO QUE LLEVA ESPACIOS)
function Mostrar([string[]]$partes){
    $texto = foreach($p in $partes){ if($p -match '\s'){ '"' + $p + '"' }else{ $p } }
    return ($texto -join " ")
}

function ComprobarDocker{
    docker info *> $null
    if($LASTEXITCODE -ne 0){
        Write-Host "DOCKER NO RESPONDE: ARRANCA DOCKER DESKTOP Y VUELVE A PROBAR" -ForegroundColor Red
        return $false
    }
    return $true
}

function ComprobarImagen([string]$imagen){
    docker image inspect $imagen *> $null
    if($LASTEXITCODE -ne 0){
        Write-Host "NO ESTA LA IMAGEN $imagen EN ESTE PC. CARGALA ANTES: docker load -i wm-imagenes.tar" -ForegroundColor Red
        return $false
    }
    return $true
}

#SI YA EXISTE UN CONTENEDOR CON ESE NOMBRE (POR EJEMPLO, LANZADO ANTES), SE PARA CON docker stop Y SE ESPERA A QUE SE BORRE
function QuitarContenedor([string]$nombre){
    docker container inspect $nombre *> $null
    if($LASTEXITCODE -ne 0){ return }
    Write-Host "YA HABIA UN CONTENEDOR $nombre EN MARCHA: SE PARA ANTES DE VOLVER A LANZARLO" -ForegroundColor Yellow
    docker stop -t 5 $nombre *> $null
    docker rm -f $nombre *> $null
    for($i = 0; $i -lt 20; $i++){
        docker container inspect $nombre *> $null
        if($LASTEXITCODE -ne 0){ return }
        Start-Sleep -Milliseconds 500
    }
}

#CERRAR LA TERMINAL CIERRA EL CLIENTE docker, PERO EL CONTENEDOR SEGUIRIA VIVO.
#ESTE MANEJADOR RECIBE EL AVISO DE WINDOWS AL CERRAR LA VENTANA (CTRL_CLOSE_EVENT) Y ENVIA SIGTERM AL CONTENEDOR:
#EL PROGRAMA MUERE IGUAL QUE UN java -jar AL CERRAR SU VENTANA
$CODIGO_CIERRE = @"
using System;
using System.Diagnostics;
using System.Runtime.InteropServices;

public static class WmCierre
{
    public delegate bool Manejador(int tipo);

    [DllImport("kernel32.dll")]
    public static extern bool SetConsoleCtrlHandler(Manejador manejador, bool anadir);

    private static Manejador manejador;
    private static string contenedor;

    public static void Vigilar(string id)
    {
        contenedor = id;
        if (manejador == null)
        {
            manejador = new Manejador(AlCerrar);
            SetConsoleCtrlHandler(manejador, true);
        }
    }

    private static bool AlCerrar(int tipo)
    {
        //2 = CTRL_CLOSE_EVENT: SE ESTA CERRANDO LA VENTANA O LA PESTANA
        if (tipo == 2 && contenedor != null)
        {
            try
            {
                ProcessStartInfo psi = new ProcessStartInfo("docker", "kill --signal SIGTERM " + contenedor);
                psi.UseShellExecute = false;
                psi.CreateNoWindow = true;
                Process p = Process.Start(psi);
                p.WaitForExit(4000);
            }
            catch { }
        }
        return false;
    }
}
"@

function VigilarCierre([string]$id, [string]$nombre){
    try{
        if(-not ("WmCierre" -as [type])){ Add-Type -TypeDefinition $CODIGO_CIERRE -Language CSharp }
        [WmCierre]::Vigilar($id)
    }catch{
        Write-Host "AVISO: CERRAR ESTA TERMINAL NO PARARA $nombre. PARA SIMULAR SU CAIDA: Ctrl+C O docker kill $nombre" -ForegroundColor Yellow
    }
}

#LANZA UN MODULO EN ESTA TERMINAL, ANCLADA A SU ENTRADA Y SALIDA
#ES LO MISMO QUE docker run -it --rm --name ..., PERO EN DOS PASOS (create + start -ai) PARA SABER EL ID DEL CONTENEDOR
function LanzarAqui([string]$nombre, [string]$imagen, [string[]]$opciones, [string[]]$argumentos, [string]$relanzar){
    $run = @("docker", "run", "-it", "--rm", "--name", $nombre) + $opciones + @($imagen) + $argumentos
    Write-Host ""
    Write-Host ("ORDEN: " + (Mostrar $run)) -ForegroundColor Cyan
    if($Simular){ return }

    try{ $Host.UI.RawUI.WindowTitle = $nombre }catch{}
    QuitarContenedor $nombre

    $crear = @("create", "-it", "--rm", "--name", $nombre) + $opciones + @($imagen) + $argumentos
    $salida = & docker @crear
    if($LASTEXITCODE -ne 0){
        Write-Host "NO SE HA PODIDO CREAR EL CONTENEDOR $nombre" -ForegroundColor Red
        return
    }
    $id = ([string]($salida | Select-Object -Last 1)).Trim()

    if(-not $SinVigilante){ VigilarCierre $id $nombre }

    Write-Host "Ctrl+C o cerrar la terminal: CAIDA DE $nombre   |   Ctrl+P y Ctrl+Q: SOLTAR LA TERMINAL SIN PARARLO" -ForegroundColor DarkGray
    Write-Host ""
    & docker start -ai $id
    $codigo = $LASTEXITCODE

    Write-Host ""
    Write-Host "$nombre HA TERMINADO (CODIGO $codigo)" -ForegroundColor Yellow
    Write-Host "PARA VOLVER A LANZARLO EN ESTA TERMINAL: .\$SCRIPT $relanzar" -ForegroundColor Yellow
}

#ABRE UNA TERMINAL NUEVA QUE EJECUTA ESTE MISMO SCRIPT CON LOS PARAMETROS INDICADOS (POR EJEMPLO -Solo 3)
#CON WINDOWS TERMINAL: UNA PESTANA EN LA VENTANA LLAMADA $ventana. SIN EL: UNA VENTANA DE POWERSHELL
function AbrirTerminal([string]$ventana, [string]$titulo, [string]$parametros){
    $orden = "powershell.exe -NoExit -ExecutionPolicy Bypass -File .\$SCRIPT $parametros"
    if($USAR_WT){
        $wt = "-w $ventana new-tab -d `"$PSScriptRoot`" --title $titulo $orden"
        if($Simular){ Write-Host "wt.exe $wt" -ForegroundColor DarkCyan; return }
        Start-Process wt.exe -ArgumentList $wt
    }else{
        if($Simular){ Write-Host "VENTANA NUEVA: $orden" -ForegroundColor DarkCyan; return }
        Start-Process powershell.exe -WorkingDirectory $PSScriptRoot -ArgumentList "-NoExit -ExecutionPolicy Bypass -File .\$SCRIPT $parametros"
    }
}

#========================================================================================================================
#CONFIGURACION

$USAR_WT = (-not $Ventanas) -and [bool](Get-Command wt.exe -ErrorAction SilentlyContinue)

$ENV_FO = LeerEnv (Join-Path $PSScriptRoot ".env")
if(-not $KafkaHost){ $KafkaHost = $ENV_FO["KAFKA_HOST"] }
if(-not $KafkaPuerto){ $KafkaPuerto = $ENV_FO["KAFKA_PUERTO"] }
if(-not $KafkaHost -or -not $KafkaPuerto){
    Write-Host "FALTA LA DIRECCION DE KAFKA: PONLA EN .env (KAFKA_HOST Y KAFKA_PUERTO) O USA -KafkaHost Y -KafkaPuerto" -ForegroundColor Red
    return
}
if((Test-Path $SECRETOS) -and -not (Test-Path $CERTIFICADO)){
    Write-Host "NO ESTA EL CERTIFICADO ${CERTIFICADO}: SIN EL, LOS OPERARIOS NO PUEDEN ENTRAR A KAFKA CON SEGURIDAD" -ForegroundColor Red
    return
}

#LO QUE SE PASA A CADA TERMINAL NUEVA, ADEMAS DE SU NUMERO
$EXTRA = " -KafkaHost $KafkaHost -KafkaPuerto $KafkaPuerto"
if($Fichero){ $EXTRA += " -Fichero" }
if($SinVigilante){ $EXTRA += " -SinVigilante" }

#========================================================================================================================
#UN OPERARIO EN ESTA TERMINAL: OPxx, CONTENEDOR fo-opxx

function OperarioAqui([int]$n){
    $id_operario = "OP{0:D2}" -f $n
    $nombre = "fo-op{0:D2}" -f $n

    #LA MISMA MEMORIA QUE EN EL docker-compose.yml
    $opciones = @("-e", "JAVA_TOOL_OPTIONS=-Xmx128m -XX:+UseSerialGC")
    #EXTRA: SASL_SSL CON KAFKA (LO MISMO QUE env_file Y WM_KAFKA_CA EN EL docker-compose.yml)
    if(Test-Path $SECRETOS){
        $opciones += @("--env-file", $SECRETOS, "-e", "WM_KAFKA_CA=/certificados/servidor.crt",
                       "-v", "${CERTIFICADO}:/certificados/servidor.crt:ro")
    }
    #IP_kafka puerto_kafka ID_operario [fichero_peticiones]
    $argumentos = @($KafkaHost, $KafkaPuerto, $id_operario)

    if($Fichero){
        $txt = "op{0:D2}.txt" -f $n
        $carpeta = Join-Path $PSScriptRoot "peticiones"
        if(Test-Path (Join-Path $carpeta $txt)){
            #LA CARPETA peticiones DEL PC SE MONTA EN /peticiones Y SE PASA LA RUTA DE DENTRO DEL CONTENEDOR
            $opciones += @("-v", "${carpeta}:/peticiones")
            $argumentos += "/peticiones/$txt"
        }else{
            Write-Host "NO EXISTE peticiones\${txt}: $id_operario SE LANZA CON MENU" -ForegroundColor Yellow
        }
    }

    LanzarAqui $nombre $IMAGEN $opciones $argumentos ("-Solo $n" + $EXTRA)
}

#========================================================================================================================
#PARAR TODOS LOS OPERARIOS

if($Parar){
    if($Simular){ Write-Host "docker stop -t 5 <todos los contenedores fo-op..>" -ForegroundColor Cyan; return }
    $ids = @(docker ps -q --filter "name=fo-op")
    if($ids.Count -eq 0){
        Write-Host "NO HAY NINGUN OPERARIO EN MARCHA"
    }else{
        docker stop -t 5 @ids | Out-Null
        Write-Host "OPERARIOS PARADOS: $($ids.Count)"
    }
    return
}

#========================================================================================================================
#UN SOLO OPERARIO, EN ESTA TERMINAL

if($Solo -gt 0){
    if(-not $Simular){
        if(-not (ComprobarDocker)){ return }
        if(-not (ComprobarImagen $IMAGEN)){ return }
    }
    OperarioAqui $Solo
    return
}

#========================================================================================================================
#VARIOS OPERARIOS, CADA UNO EN SU TERMINAL

if($Hasta -lt $Desde){
    Write-Host "-Hasta TIENE QUE SER MAYOR O IGUAL QUE -Desde" -ForegroundColor Red
    return
}
if(-not $Simular){
    if(-not (ComprobarDocker)){ return }
    if(-not (ComprobarImagen $IMAGEN)){ return }
}

$total = $Hasta - $Desde + 1
Write-Host "KAFKA: ${KafkaHost}:$KafkaPuerto"
if(Test-Path $SECRETOS){ Write-Host "KAFKA CON SEGURIDAD (SASL_SSL): USUARIO Y CONTRASENA DE secretos.env" }else{ Write-Host "KAFKA SIN SEGURIDAD: NO HAY secretos.env EN ESTA CARPETA" }
if($Fichero){ Write-Host "MODO: FICHERO (peticiones\opXX.txt)" }else{ Write-Host "MODO: MENU" }
if($USAR_WT){
    Write-Host "SE ABREN $total PESTANAS EN LA VENTANA 'operarios' DE WINDOWS TERMINAL"
}else{
    Write-Host "SE ABREN $total VENTANAS DE POWERSHELL"
}

for($n = $Desde; $n -le $Hasta; $n++){
    $titulo = "fo-op{0:D2}" -f $n
    AbrirTerminal "operarios" $titulo ("-Solo $n" + $EXTRA)
    if($Simular){
        OperarioAqui $n
    }else{
        Start-Sleep -Milliseconds ([int]($Pausa * 1000))
    }
}

Write-Host ""
Write-Host "LISTO. ORDENES UTILES:" -ForegroundColor Green
Write-Host "  docker ps --filter name=fo-op                        QUE OPERARIOS ESTAN EN MARCHA"
Write-Host "  docker kill fo-op05                                  CAIDA DE GOLPE (SIGKILL): KAFKA TARDA ~45 s EN SOLTAR SU GRUPO"
Write-Host "  .\$SCRIPT -Desde 21 -Hasta 21                OPERARIO NUEVO EN OTRA TERMINAL"
Write-Host "  .\$SCRIPT -Solo 5                            RELANZAR OP05 EN LA TERMINAL ACTUAL"
Write-Host "  .\$SCRIPT -Parar                             PARAR TODOS"