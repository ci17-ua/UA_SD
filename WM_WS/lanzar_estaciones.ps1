<#
=========================================================================================================================
LANZA ESTACIONES DE RIEGO (MONITOR + ENGINE) CON DOCKER, CADA MODULO EN SU PROPIA TERMINAL ANCLADA AL PROGRAMA
Equivale a abrir dos terminales por estacion y escribir en cada una:
    docker run -it --rm --name monitor-ws01 --network wm-estaciones --ip 10.77.1.1 -e WM_REGISTRY_URL=<URL_registry>
               -v wm_ws_secretos-monitores:/data -v ..\certificados\servidor.crt:/certificados/servidor.crt:ro
               wm-ws-monitor 5000 <IP_central> <puerto_central> WS-01 "Parque Norte"
    docker run -it --rm --name engine-ws01 --network wm-estaciones -v wm_ws_riegos:/data wm-ws-engine <IP_kafka> <puerto_kafka> 10.77.1.1 5000
Cada Monitor tiene una IP fija en la red de Docker wm-estaciones (WS-N: 10.77.1.N) y su Engine se conecta a esa IP, no al nombre:
el nombre de un contenedor solo existe mientras esta en marcha, y si el Engine no lo encuentra termina (UnknownHostException).
Con la IP, si el Monitor se cae el Engine se queda "averiado" reintentando cada 3 s hasta que vuelve

Se lanza desde esta carpeta (WM_WS). Las direcciones se leen del fichero .env (CENTRAL_HOST, CENTRAL_PUERTO, KAFKA_HOST, KAFKA_PUERTO
Y REGISTRY_URL). RELEASE 2: cada Monitor se da de alta solo en WM_Registry la primera vez (confiando en ..\certificados\servidor.crt)
y guarda su secreto en el volumen wm_ws_secretos-monitores, el mismo que usa el docker-compose.yml: da igual lanzar una estacion
con el compose o con este script
EXTRA (seguridad de Kafka): si en esta carpeta esta secretos.env (WM_KAFKA_USUARIO y WM_KAFKA_CLAVE), cada Engine entra a Kafka
con usuario y contrasena por SSL, igual que con el docker-compose.yml. Sin el fichero, Kafka va sin seguridad como en la Release 1
Las ubicaciones son las del docker-compose.yml (WS-21 en adelante: "Parque WS-21"...)
No compila nada: necesita las imagenes wm-ws-monitor y wm-ws-engine ya construidas (docker compose build monitor-ws01 engine-ws01)
o cargadas (docker load -i wm-imagenes.tar)

USO
  powershell -ExecutionPolicy Bypass -File .\lanzar_estaciones.ps1                         WS-01..WS-20 (Monitor y Engine)
  powershell -ExecutionPolicy Bypass -File .\lanzar_estaciones.ps1 -Hasta 15               WS-01..WS-15
  powershell -ExecutionPolicy Bypass -File .\lanzar_estaciones.ps1 -Desde 21 -Hasta 21     una estacion nueva (WS-21) en otra terminal
  powershell -ExecutionPolicy Bypass -File .\lanzar_estaciones.ps1 -Desde 5 -Hasta 5 -Pieza engine    solo el Engine de WS-05
  powershell -ExecutionPolicy Bypass -File .\lanzar_estaciones.ps1 -Solo 5 -Pieza engine   el Engine de WS-05 en ESTA terminal
  powershell -ExecutionPolicy Bypass -File .\lanzar_estaciones.ps1 -Parar                  para todos los Monitors y Engines
  Anadiendo -Simular a cualquiera de las anteriores, solo ensena las ordenes que ejecutaria, sin ejecutar nada

OTRAS OPCIONES
  -CentralHost -CentralPuerto -KafkaHost -KafkaPuerto -RegistryUrl   en vez de lo que diga el .env
  -TramasError 0.3     probabilidad de enviar tramas con el LRC mal (demostracion de NACK). -Traza: ensena cada trama
  -Ventanas            ventanas sueltas aunque este Windows Terminal
                       (por defecto: una pestana por estacion, con el Monitor a la izquierda y el Engine a la derecha)
  -SinVigilante        cerrar la terminal NO para el modulo (por defecto si lo para, como una caida)
  -Pausa 1.5           segundos entre una estacion y la siguiente

EN CADA TERMINAL
  Ctrl+C              el modulo se cae (Ctrl+C en el programa)
  Cerrar la terminal  el modulo se cae (cierre subito de la ventana o del panel)
  Ctrl+P y Ctrl+Q     suelta la terminal y el modulo sigue en segundo plano (docker attach engine-wsXX para volver)
=========================================================================================================================
#>
param(
    [int]$Desde = 1,
    [int]$Hasta = 20,
    [int]$Solo = 0,
    [ValidateSet("ambas", "monitor", "engine")]
    [string]$Pieza = "ambas",
    [switch]$Parar,
    [switch]$Ventanas,
    [switch]$SinVigilante,
    [switch]$Simular,
    [switch]$Traza,
    [string]$CentralHost = "",
    [string]$CentralPuerto = "",
    [string]$KafkaHost = "",
    [string]$KafkaPuerto = "",
    [string]$RegistryUrl = "",
    [string]$TramasError = "0",
    [double]$Pausa = 1.5,
    [string]$Prefijo = "10.77"
)

$IMAGEN_MONITOR = "wm-ws-monitor"
$IMAGEN_ENGINE = "wm-ws-engine"
$RED = "wm-estaciones"    #RED DE DOCKER DONDE CADA MONITOR TIENE SU IP FIJA (LA CREA ESTE SCRIPT CON SU SUBRED)
$SUBRED = "$Prefijo.0.0/16"
#LOS MISMOS VOLUMENES QUE EL docker-compose.yml (PROYECTO wm_ws): UNA ESTACION LANZADA CON EL COMPOSE O CON ESTE SCRIPT ES LA MISMA
$VOLUMEN = "wm_ws_riegos"    #FICHEROS riego-<ID>.txt DE LOS ENGINES (EL RIEGO A MEDIAS SI UN ENGINE SE CAE)
$VOLUMEN_SECRETOS = "wm_ws_secretos-monitores"    #FICHEROS secreto-<ID>.txt DE LOS MONITORS (SU ALTA EN WM_Registry)
#CERTIFICADO DE LA NUBE EN EL QUE CONFIAN LOS MONITORS (HTTPS CON EL REGISTRY Y TLS CON CENTRAL)
$CERTIFICADO = Join-Path (Split-Path $PSScriptRoot -Parent) "certificados\servidor.crt"
#EXTRA: USUARIO Y CONTRASENA DE KAFKA DE LOS ENGINES (NO ESTA EN GITHUB). SI NO EXISTE, KAFKA VA SIN SEGURIDAD
$SECRETOS = Join-Path $PSScriptRoot "secretos.env"
$SCRIPT = Split-Path -Leaf $PSCommandPath

#SI ESTA TERMINAL NO ENCUENTRA docker (WINDOWS TERMINAL ABIERTO ANTES DE INSTALAR DOCKER DESKTOP: SUS PESTANAS NUEVAS
#HEREDAN EL PATH ANTIGUO), SE ANADE A ESTA TERMINAL LA CARPETA DE docker.exe. NO CAMBIA NADA DE FORMA PERMANENTE
if(-not (Get-Command docker -ErrorAction SilentlyContinue)){
    $carpetas_docker = @(
        "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin",
        "$env:ProgramFiles\Docker\Docker\resources\bin"
    )
    foreach($c in $carpetas_docker){
        if(Test-Path (Join-Path $c "docker.exe")){
            $env:Path += ";$c"
            break
        }
    }
}

#========================================================================================================================
#AUXILIARES (IGUALES EN lanzar_operarios.ps1)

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

#LA RED SE CREA LA PRIMERA VEZ CON UNA SUBRED ELEGIDA POR NOSOTROS Y UNA ETIQUETA: DOCKER SOLO DEJA DAR IP FIJAS (--ip)
#EN REDES CON LA SUBRED CONFIGURADA A MANO. LA ETIQUETA DISTINGUE NUESTRA RED DE UNA QUE DOCKER HAYA CREADO CON SU PROPIA SUBRED
#(EL VOLUMEN wm-riegos LO CREA docker AL USARLO)
function AsegurarRed{
    $datos = docker network inspect -f "{{json .Labels}} {{range .IPAM.Config}}{{.Subnet}}{{end}}" $RED 2> $null
    if($LASTEXITCODE -eq 0){
        $datos = "$datos".Trim()
        if($datos.Contains("wm.ipfijas") -and $datos.EndsWith($SUBRED)){ return $true }
        #EXISTE PERO NO ES COMO LA NECESITAMOS: SE VUELVE A CREAR SI NO TIENE CONTENEDORES
        $conectados = docker network inspect -f "{{len .Containers}}" $RED 2> $null
        if("$conectados".Trim() -ne "0"){
            Write-Host "LA RED $RED EXISTE CON OTRA CONFIGURACION Y TIENE CONTENEDORES." -ForegroundColor Red
            Write-Host "PARA LAS ESTACIONES CON .\$SCRIPT -Parar Y VUELVE A LANZARLAS" -ForegroundColor Red
            return $false
        }
        docker network rm $RED *> $null
    }
    $salida = docker network create --subnet $SUBRED --label wm.ipfijas=si $RED 2>&1
    if($LASTEXITCODE -ne 0){
        Write-Host "NO SE HA PODIDO CREAR LA RED $RED CON LA SUBRED $SUBRED" -ForegroundColor Red
        Write-Host "$salida" -ForegroundColor Red
        Write-Host "PRUEBA CON OTRA SUBRED, POR EJEMPLO: -Prefijo 10.78" -ForegroundColor Red
        return $false
    }
    Write-Host "RED DE DOCKER $RED CREADA ($SUBRED)"
    return $true
}

#IP FIJA DEL MONITOR DE LA ESTACION N: <Prefijo>.1.N
function IpMonitor([int]$n){
    return "$Prefijo.1.$n"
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

#ORDEN QUE EJECUTA CADA TERMINAL NUEVA: ESTE MISMO SCRIPT CON LOS PARAMETROS INDICADOS (POR EJEMPLO -Solo 3 -Pieza engine)
function OrdenTerminal([string]$parametros){
    return "powershell.exe -NoExit -ExecutionPolicy Bypass -File .\$SCRIPT $parametros"
}

#ABRE LA TERMINAL (O LAS DOS) DE UNA ESTACION
#CON WINDOWS TERMINAL: UNA PESTANA POR ESTACION EN LA VENTANA "estaciones", PARTIDA EN DOS (MONITOR | ENGINE)
#SIN EL: UNA VENTANA DE POWERSHELL POR MODULO
function AbrirEstacion([int]$n){
    $p_monitor = "-Solo $n -Pieza monitor" + $EXTRA
    $p_engine = "-Solo $n -Pieza engine" + $EXTRA
    $t_monitor = "monitor-ws{0:D2}" -f $n
    $t_engine = "engine-ws{0:D2}" -f $n
    $d = "-d `"$PSScriptRoot`""

    if($USAR_WT){
        if($Pieza -eq "ambas"){
            $wt = "-w estaciones new-tab $d --title $t_monitor " + (OrdenTerminal $p_monitor) + " ; split-pane -V $d --title $t_engine " + (OrdenTerminal $p_engine)
        }elseif($Pieza -eq "monitor"){
            $wt = "-w estaciones new-tab $d --title $t_monitor " + (OrdenTerminal $p_monitor)
        }else{
            $wt = "-w estaciones new-tab $d --title $t_engine " + (OrdenTerminal $p_engine)
        }
        if($Simular){ Write-Host "wt.exe $wt" -ForegroundColor DarkCyan; return }
        Start-Process wt.exe -ArgumentList $wt
    }else{
        $lista = @()
        if($Pieza -ne "engine"){ $lista += $p_monitor }
        if($Pieza -ne "monitor"){ $lista += $p_engine }
        foreach($p in $lista){
            if($Simular){ Write-Host ("VENTANA NUEVA: " + (OrdenTerminal $p)) -ForegroundColor DarkCyan; continue }
            Start-Process powershell.exe -WorkingDirectory $PSScriptRoot -ArgumentList "-NoExit -ExecutionPolicy Bypass -File .\$SCRIPT $p"
        }
    }
}

#========================================================================================================================
#CONFIGURACION

$USAR_WT = (-not $Ventanas) -and [bool](Get-Command wt.exe -ErrorAction SilentlyContinue)

$ENV_WS = LeerEnv (Join-Path $PSScriptRoot ".env")
if(-not $CentralHost){ $CentralHost = $ENV_WS["CENTRAL_HOST"] }
if(-not $CentralPuerto){ $CentralPuerto = $ENV_WS["CENTRAL_PUERTO"] }
if(-not $KafkaHost){ $KafkaHost = $ENV_WS["KAFKA_HOST"] }
if(-not $KafkaPuerto){ $KafkaPuerto = $ENV_WS["KAFKA_PUERTO"] }
if(-not $RegistryUrl){ $RegistryUrl = $ENV_WS["REGISTRY_URL"] }
if(-not $CentralHost -or -not $CentralPuerto -or -not $KafkaHost -or -not $KafkaPuerto -or -not $RegistryUrl){
    Write-Host "FALTAN DIRECCIONES: PON CENTRAL_HOST, CENTRAL_PUERTO, KAFKA_HOST, KAFKA_PUERTO Y REGISTRY_URL EN .env (O USA LOS PARAMETROS)" -ForegroundColor Red
    return
}
if(-not (Test-Path $CERTIFICADO)){
    Write-Host "NO ESTA EL CERTIFICADO ${CERTIFICADO}: SIN EL, LOS MONITORS NO PUEDEN HABLAR CON EL REGISTRY NI CON CENTRAL" -ForegroundColor Red
    return
}

#UBICACIONES DEL docker-compose.yml: LINEAS ... "WS-01", "Parque Norte"]
$UBICACIONES = @{}
$COMPOSE = Join-Path $PSScriptRoot "docker-compose.yml"
if(Test-Path $COMPOSE){
    foreach($linea in Get-Content -Path $COMPOSE -Encoding UTF8){
        if($linea -match '"(WS-\d+)",\s*"([^"]+)"\s*\]'){
            $UBICACIONES[$Matches[1]] = $Matches[2]
        }
    }
}

#LO QUE SE PASA A CADA TERMINAL NUEVA, ADEMAS DE SU NUMERO Y SU PIEZA
$EXTRA = " -CentralHost $CentralHost -CentralPuerto $CentralPuerto -KafkaHost $KafkaHost -KafkaPuerto $KafkaPuerto -RegistryUrl $RegistryUrl -TramasError $TramasError -Prefijo $Prefijo"
if($Traza){ $EXTRA += " -Traza" }
if($SinVigilante){ $EXTRA += " -SinVigilante" }

#========================================================================================================================
#UN MODULO DE UNA ESTACION EN ESTA TERMINAL

function EstacionAqui([int]$n, [string]$pieza){
    $id_estacion = "WS-{0:D2}" -f $n
    $monitor = "monitor-ws{0:D2}" -f $n
    $engine = "engine-ws{0:D2}" -f $n

    #LA MISMA CONFIGURACION QUE EN EL docker-compose.yml
    $variables = @("-e", "WM_TRAMAS_ERROR=$TramasError")
    if($Traza){ $variables += @("-e", "WM_TRAMAS_TRAZA=1") }

    if($pieza -eq "monitor"){
        $ubicacion = $UBICACIONES[$id_estacion]
        if(-not $ubicacion){ $ubicacion = "Parque $id_estacion" }
        $opciones = @("--network", $RED, "--ip", (IpMonitor $n), "-e", "JAVA_TOOL_OPTIONS=-Xmx64m -XX:+UseSerialGC",
                      "-e", "WM_REGISTRY_URL=$RegistryUrl",
                      "-v", "${VOLUMEN_SECRETOS}:/data",
                      "-v", "${CERTIFICADO}:/certificados/servidor.crt:ro") + $variables
        #puerto_escucha_motor IP_central puerto_central ID_estacion ubicacion
        $argumentos = @("5000", $CentralHost, $CentralPuerto, $id_estacion, $ubicacion)
        LanzarAqui $monitor $IMAGEN_MONITOR $opciones $argumentos ("-Solo $n -Pieza monitor" + $EXTRA)
    }else{
        $opciones = @("--network", $RED, "-v", "${VOLUMEN}:/data", "-e", "JAVA_TOOL_OPTIONS=-Xmx128m -XX:+UseSerialGC") + $variables
        #EXTRA: SASL_SSL CON KAFKA (LO MISMO QUE env_file Y WM_KAFKA_CA EN EL docker-compose.yml)
        if(Test-Path $SECRETOS){
            $opciones += @("--env-file", $SECRETOS, "-e", "WM_KAFKA_CA=/certificados/servidor.crt",
                           "-v", "${CERTIFICADO}:/certificados/servidor.crt:ro")
        }
        #IP_kafka puerto_kafka IP_monitor puerto_monitor (LA IP FIJA DE SU MONITOR: SI EL MONITOR NO ESTA, EL ENGINE REINTENTA)
        $argumentos = @($KafkaHost, $KafkaPuerto, (IpMonitor $n), "5000")
        LanzarAqui $engine $IMAGEN_ENGINE $opciones $argumentos ("-Solo $n -Pieza engine" + $EXTRA)
    }
}

#UNA IP FIJA POR MONITOR: <Prefijo>.1.1 A <Prefijo>.1.254
if($Hasta -gt 254 -or $Solo -gt 254){
    Write-Host "COMO MUCHO WS-254 (UNA IP FIJA POR MONITOR)" -ForegroundColor Red
    return
}

#========================================================================================================================
#PARAR TODAS LAS ESTACIONES

if($Parar){
    if($Simular){ Write-Host "docker stop -t 5 <todos los contenedores engine-ws.. y monitor-ws..>" -ForegroundColor Cyan; return }
    $ids = @(docker ps -q --filter "name=engine-ws") + @(docker ps -q --filter "name=monitor-ws")
    if($ids.Count -eq 0){
        Write-Host "NO HAY NINGUNA ESTACION EN MARCHA"
    }else{
        docker stop -t 5 @ids | Out-Null
        Write-Host "CONTENEDORES PARADOS: $($ids.Count)"
    }
    return
}

#========================================================================================================================
#UN SOLO MODULO, EN ESTA TERMINAL

if($Solo -gt 0){
    if($Pieza -eq "ambas"){
        Write-Host "CON -Solo HAY QUE DECIR QUE MODULO: -Pieza monitor O -Pieza engine (CADA UNO VA EN SU TERMINAL)" -ForegroundColor Red
        return
    }
    if(-not $Simular){
        if(-not (ComprobarDocker)){ return }
        if($Pieza -eq "monitor"){
            if(-not (ComprobarImagen $IMAGEN_MONITOR)){ return }
        }else{
            if(-not (ComprobarImagen $IMAGEN_ENGINE)){ return }
        }
        if(-not (AsegurarRed)){ return }
    }
    EstacionAqui $Solo $Pieza
    return
}

#========================================================================================================================
#VARIAS ESTACIONES, CADA MODULO EN SU TERMINAL

if($Hasta -lt $Desde){
    Write-Host "-Hasta TIENE QUE SER MAYOR O IGUAL QUE -Desde" -ForegroundColor Red
    return
}
if(-not $Simular){
    if(-not (ComprobarDocker)){ return }
    if(-not (ComprobarImagen $IMAGEN_MONITOR)){ return }
    if(-not (ComprobarImagen $IMAGEN_ENGINE)){ return }
    if(-not (AsegurarRed)){ return }
}

$total = $Hasta - $Desde + 1
Write-Host "CENTRAL: ${CentralHost}:$CentralPuerto   KAFKA: ${KafkaHost}:$KafkaPuerto   REGISTRY: $RegistryUrl"
if(Test-Path $SECRETOS){ Write-Host "KAFKA CON SEGURIDAD (SASL_SSL): USUARIO Y CONTRASENA DE secretos.env" }else{ Write-Host "KAFKA SIN SEGURIDAD: NO HAY secretos.env EN ESTA CARPETA" }
if($USAR_WT){
    Write-Host "SE ABREN $total PESTANAS EN LA VENTANA 'estaciones' DE WINDOWS TERMINAL ($Pieza)"
}else{
    Write-Host "SE ABREN LAS VENTANAS DE POWERSHELL DE $total ESTACIONES ($Pieza)"
}

for($n = $Desde; $n -le $Hasta; $n++){
    AbrirEstacion $n
    if($Simular){
        if($Pieza -ne "engine"){ EstacionAqui $n "monitor" }
        if($Pieza -ne "monitor"){ EstacionAqui $n "engine" }
    }else{
        Start-Sleep -Milliseconds ([int]($Pausa * 1000))
    }
}

Write-Host ""
Write-Host "LISTO. ORDENES UTILES:" -ForegroundColor Green
Write-Host "  docker ps --filter name=-ws                                   QUE MODULOS ESTAN EN MARCHA"
Write-Host "  docker kill engine-ws05                                      CAIDA DE GOLPE DE UN ENGINE (O monitor-ws05)"
Write-Host "  .\$SCRIPT -Desde 21 -Hasta 21                  ESTACION NUEVA EN OTRA TERMINAL"
Write-Host "  .\$SCRIPT -Desde 5 -Hasta 5 -Pieza engine      RELANZAR EL ENGINE DE WS-05 EN OTRA TERMINAL"
Write-Host "  .\$SCRIPT -Solo 5 -Pieza engine                RELANZARLO EN LA TERMINAL ACTUAL"
Write-Host "  .\$SCRIPT -Parar                               PARAR TODAS"