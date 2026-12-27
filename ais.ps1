<#
.SYNOPSIS
  Lance la plateforme AIS sous Windows avec Docker Desktop, étape par étape.
.DESCRIPTION
  Sans argument, le script affiche un menu. Avec un argument, il exécute une seule action :
    verifier    contrôle Docker, la mémoire, le disque, les ports et le jeu de données
    installer   crée .env (mots de passe aléatoires), télécharge et construit les images
    batch       Airflow : Bronze, Silver, Great Expectations, Gold, cube, MLlib, MLflow, publication
    dashboards  Superset (tableau de bord métier) et Grafana
    tempsreel   NiFi, Kafka, Spark Streaming et rejeu d'une journée dans Grafana
    reconcilier compare le batch et le temps réel dans Gold (à lancer après tempsreel)
    catalogue   OpenMetadata : tables, étiquettes RGPD, lignage, glossaire
    tout        toutes les étapes à la suite
    tests       tests unitaires des règles métier
    etat        conteneurs, mémoire utilisée et adresses
    acces       adresses et mots de passe
    arreter     arrête tout, les données sont conservées
    supprimer   supprime conteneurs et données (demande une confirmation)
.EXAMPLE
  .\ais.cmd batch
#>
[CmdletBinding()]
param(
    [ValidateSet('menu', 'verifier', 'installer', 'batch', 'dashboards', 'tempsreel', 'reconcilier', 'catalogue', 'tout',
        'tests', 'etat', 'acces', 'arreter', 'supprimer')]
    [string]$Action = 'menu',
    # Journée historique à rejouer à l'étape « tempsreel »
    [ValidatePattern('^\d{4}-\d{2}-\d{2}$')]
    [string]$Jour = '2026-10-15',
    # Ne pas ouvrir le navigateur
    [switch]$SansNavigateur
)

Set-StrictMode -Version 2.0
$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch { Write-Verbose 'console sans UTF-8' }

$Donnees = 'landing/ais_maroc_2026-05_2026-10.parquet'
$DagId = 'ais_batch_pipeline'
# « compose » avec tous les profils, pour agir sur l'ensemble des conteneurs
$ComposeTout = @('compose', '--profile', 'batch', '--profile', 'viz', '--profile', 'ingest', '--profile', 'catalog', '--profile', 'tools')

function Write-Titre([string]$Texte) { Write-Host "`n=== $Texte ===" -ForegroundColor Cyan }
function Write-Ok([string]$Texte) { Write-Host "[OK] $Texte" -ForegroundColor Green }
function Write-Attention([string]$Texte) { Write-Host "[!]  $Texte" -ForegroundColor Yellow }

# Docker écrit sa progression sur la sortie d'erreur. Windows PowerShell 5.1 la prendrait pour une panne :
# on ne juge donc que le code de retour.
function Invoke-Docker {
    param([string[]]$Arguments, [string]$Echec = '')
    $ancien = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { & docker @Arguments | Out-Host } finally { $ErrorActionPreference = $ancien }
    if ($LASTEXITCODE -ne 0) {
        if (-not $Echec) { $Echec = "la commande « docker $($Arguments -join ' ') » a échoué" }
        throw $Echec
    }
}

# Même chose, mais renvoie le texte affiché par la commande ($null si elle échoue).
function Get-Docker {
    param([string[]]$Arguments)
    $ancien = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { $sortie = & docker @Arguments 2>$null } finally { $ErrorActionPreference = $ancien }
    if ($LASTEXITCODE -ne 0) { return $null }
    return ($sortie -join "`n")
}

function Get-Reglages {
    $r = @{}
    if (Test-Path -LiteralPath '.env') {
        foreach ($ligne in [IO.File]::ReadAllLines((Join-Path $PSScriptRoot '.env'))) {
            if ($ligne -match '^([A-Z_]+)=(.*)$') { $r[$Matches[1]] = $Matches[2].Trim() }
        }
    }
    return $r
}

function Get-Port([string]$Nom, [int]$Defaut) {
    $r = Get-Reglages
    if ($r.ContainsKey($Nom) -and $r[$Nom]) { return [int]$r[$Nom] }
    return $Defaut
}

function Open-Page([string]$Url) {
    if (-not $SansNavigateur) { try { Start-Process $Url } catch { Write-Attention "Ouvrir $Url dans le navigateur" } }
}

function New-Secret([int]$Longueur = 24) {
    $alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789'
    $octets = New-Object byte[] $Longueur
    $alea = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $alea.GetBytes($octets) } finally { $alea.Dispose() }
    return -join ($octets | ForEach-Object { $alphabet[$_ % $alphabet.Length] })
}

function Initialize-Env {
    if (Test-Path -LiteralPath '.env') { Write-Ok 'Fichier .env déjà présent, conservé'; return }
    $secrets = 'AIS_MMSI_SALT', 'AIS_PG_PASSWORD', 'BI_READER_PASSWORD', 'NIFI_PASSWORD', 'AIRFLOW_ADMIN_PASSWORD',
    'AIRFLOW_SECRET_KEY', 'SUPERSET_ADMIN_PASSWORD', 'SUPERSET_SECRET_KEY', 'GRAFANA_PASSWORD'
    $lignes = foreach ($ligne in [IO.File]::ReadAllLines((Join-Path $PSScriptRoot '.env.example'))) {
        $nom = ($ligne -split '=')[0]
        if ($secrets -contains $nom) { "$nom=$(New-Secret)" }
        elseif ($nom -eq 'OPENMETADATA_PASSWORD') { "$nom=Aa1!$(New-Secret 16)" }
        else { $ligne }
    }
    # UTF-8 sans BOM et fins de ligne LF : c'est ce que Docker Compose attend
    [IO.File]::WriteAllText((Join-Path $PSScriptRoot '.env'), (($lignes -join "`n") + "`n"))
    Write-Ok 'Fichier .env créé avec des mots de passe aléatoires'
}

function Test-Prerequis {
    Write-Titre 'Vérifications'
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
        throw 'Docker Desktop n''est pas installé. Voir docs/guide_windows.md, partie 1.'
    }
    $info = Get-Docker @('info', '--format', '{{.OSType}} {{.MemTotal}} {{.NCPU}}')
    if (-not $info) { throw 'Docker Desktop ne répond pas. Ouvre-le, attends « Engine running », puis relance.' }
    $os, $memoire, $cpu = $info.Trim() -split ' '
    if ($os -ne 'linux') { throw 'Docker est en mode conteneurs Windows : clic droit sur son icône, « Switch to Linux containers ».' }
    if ($null -eq (Get-Docker @('compose', 'version'))) { throw 'Docker Compose est absent : mets Docker Desktop à jour.' }
    $go = [math]::Round([double]$memoire / 1GB, 1)
    Write-Ok "Docker fonctionne : $cpu processeurs, $go Go de mémoire"
    if ($go -lt 7) {
        Write-Attention "Il faut au moins 7,5 Go pour Docker, 10 de préférence : voir « Mémoire » dans docs/guide_windows.md"
    }

    if (-not (Test-Path -LiteralPath $Donnees)) {
        throw "Jeu de données absent : place ais_maroc_2026-05_2026-10.parquet (153 Mo) dans le dossier landing."
    }
    $taille = (Get-Item -LiteralPath $Donnees).Length
    if ($taille -ne 160394949) { Write-Attention "Le jeu de données fait $taille octets au lieu de 160394949 : téléchargement incomplet ?" }
    else { Write-Ok 'Jeu de données présent et complet' }

    $lecteur = (Get-Item -LiteralPath $PSScriptRoot).PSDrive
    if ($lecteur -and $lecteur.Free -and $lecteur.Free -lt 30GB) {
        Write-Attention "Il reste $([math]::Round($lecteur.Free / 1GB)) Go sur le disque $($lecteur.Name): il en faut environ 30 au total"
    }
    if ($PSScriptRoot -match 'OneDrive') {
        Write-Attention 'Le dossier est dans OneDrive, ce qui ralentit tout : déplace-le vers C:\plateforme-ais'
    }
    Test-Port
}

function Test-Port {
    # Ports déjà pris par un autre programme (ceux de nos propres conteneurs sont ignorés)
    $noms = @{
        PORT_AIRFLOW = 8080; PORT_MLFLOW = 5000; PORT_SUPERSET = 8088; PORT_GRAFANA = 3000; PORT_NIFI = 8443
        PORT_OPENMETADATA = 8585; PORT_POSTGRES = 5433; PORT_KAFKA = 9092
    }
    $notres = [string](Get-Docker @('ps', '--filter', 'label=com.docker.compose.project=plateforme-ais', '--format', '{{.Ports}}'))
    $pris = @()
    foreach ($nom in $noms.Keys) {
        $port = Get-Port $nom $noms[$nom]
        if ($notres -match ":$port->") { continue }
        $client = New-Object System.Net.Sockets.TcpClient
        try {
            if ($client.ConnectAsync('127.0.0.1', $port).Wait(500)) { $pris += "$port ($nom)" }
        }
        catch { Write-Verbose "port $port libre" }
        finally { $client.Dispose() }
    }
    if ($pris) { throw "Ports déjà utilisés par un autre programme : $($pris -join ', '). Change-les dans .env, puis relance." }
    Write-Ok 'Ports libres'
}

function Test-Installation {
    if (-not (Test-Path -LiteralPath '.env') -or $null -eq (Get-Docker @('image', 'inspect', 'plateforme-ais:latest'))) {
        throw 'La plateforme n''est pas installée : lance d''abord « .\ais.cmd installer ».'
    }
}

function Install-Plateforme {
    Test-Prerequis
    Initialize-Env
    Write-Titre 'Téléchargement et construction des images (15 à 40 min la première fois, selon la connexion)'
    Invoke-Docker @('compose', 'build', 'tools', 'superset') 'Construction interrompue. Vérifie la connexion internet et relance : le travail déjà fait est conservé.'
    Invoke-Docker ($ComposeTout + @('pull', '--ignore-buildable')) 'Téléchargement interrompu. Relance la même commande : elle reprend où elle s''est arrêtée.'
    Write-Ok 'Images prêtes'
}

# Arrête les services des autres étapes, pour tenir dans la mémoire du PC. PostgreSQL et Grafana restent allumés.
function Stop-Autres([string[]]$Garder) {
    $lourds = @('airflow', 'mlflow', 'superset', 'nifi', 'kafka', 'speed-layer', 'openmetadata', 'opensearch')
    $actifs = [string](Get-Docker @('compose', 'ps', '--services', '--status', 'running')) -split "`n"
    $stop = @($lourds | Where-Object { $actifs -contains $_ -and $Garder -notcontains $_ })
    if ($stop) {
        Write-Host "Arrêt de $($stop -join ', ') pour libérer la mémoire (les données restent)"
        Invoke-Docker ($ComposeTout + 'stop' + $stop)
    }
}

function Get-DagRun {
    $json = Get-Docker @('compose', 'exec', '-T', 'airflow', 'airflow', 'dags', 'list-runs', '-d', $DagId, '-o', 'json')
    if (-not $json) { return $null }
    $debut = $json.IndexOf('[{')
    if ($debut -lt 0) { return $null }
    $runs = $json.Substring($debut) | ConvertFrom-Json
    return @($runs | Sort-Object start_date -Descending)[0]
}

function Start-Batch {
    Test-Installation
    Write-Titre 'Batch : Airflow lance Spark, Great Expectations et MLlib'
    Stop-Autres @('airflow', 'mlflow')
    Invoke-Docker @('compose', '--profile', 'batch', 'up', '-d', '--wait', '--wait-timeout', '600') 'Airflow n''a pas démarré : voir « docker compose logs airflow ».'
    $url = "http://localhost:$(Get-Port 'PORT_AIRFLOW' 8080)/dags/$DagId/grid"
    Write-Ok "Airflow : $url (compte admin, mot de passe : .\ais.cmd acces)"
    Open-Page $url

    $avant = Get-DagRun
    if ($avant -and $avant.state -in 'running', 'queued') { Write-Host 'Une exécution est déjà en cours, je la suis.'; $ancienId = '' }
    else {
        $ancienId = if ($avant) { $avant.run_id } else { '' }
        # Au tout premier passage, activer le DAG suffit : Airflow lance l'exécution planifiée de la veille.
        Invoke-Docker @('compose', 'exec', '-T', 'airflow', 'airflow', 'dags', 'unpause', $DagId)
        if ($avant) { Invoke-Docker @('compose', 'exec', '-T', 'airflow', 'airflow', 'dags', 'trigger', $DagId) }
    }

    $chrono = [Diagnostics.Stopwatch]::StartNew()
    $vus = @{}
    $run = $null
    while ($chrono.Elapsed.TotalMinutes -lt 120) {
        Start-Sleep -Seconds 10
        $run = Get-DagRun
        if (-not $run -or $run.run_id -eq $ancienId) { continue }
        $json = Get-Docker @('compose', 'exec', '-T', 'airflow', 'airflow', 'tasks', 'states-for-dag-run', $DagId, $run.run_id, '-o', 'json')
        if ($json -and $json.IndexOf('[{') -ge 0) {
            foreach ($t in ($json.Substring($json.IndexOf('[{')) | ConvertFrom-Json)) {
                if ($t.state -in 'success', 'failed', 'skipped', 'up_for_retry' -and $vus[$t.task_id] -ne $t.state) {
                    $vus[$t.task_id] = $t.state
                    Write-Host ('  {0,5:n1} min  {1,-24} {2}' -f $chrono.Elapsed.TotalMinutes, $t.task_id, $t.state)
                }
            }
        }
        if ($run.state -in 'success', 'failed') { break }
    }
    if (-not $run -or $run.state -ne 'success') {
        throw "La chaîne batch n'a pas abouti. Dans Airflow, clique sur la case rouge puis « Logs » : $url"
    }
    Write-Ok "Chaîne batch terminée. MLflow : http://localhost:$(Get-Port 'PORT_MLFLOW' 5000)"
}

function Start-Dashboard {
    Test-Installation
    Write-Titre 'Tableaux de bord : Superset et Grafana'
    Stop-Autres @('superset')
    Invoke-Docker @('compose', '--profile', 'viz', 'up', '-d', '--wait', '--wait-timeout', '600') 'Superset n''a pas démarré : voir « docker compose logs superset ».'
    $n = Get-Docker @('compose', 'exec', '-T', 'postgres', 'psql', '-U', 'ais', '-d', 'ais', '-tAc', "SELECT to_regclass('ais_gold.wait_cube') IS NOT NULL")
    if (([string]$n).Trim() -ne 't') { throw 'La couche Gold n''est pas encore publiée : lance d''abord « .\ais.cmd batch ».' }
    Invoke-Docker @('compose', 'exec', '-T', 'superset', 'python', '-W', 'ignore', '/app/ais/create_dashboard.py') 'Création du tableau de bord Superset en échec.'
    $url = "http://localhost:$(Get-Port 'PORT_SUPERSET' 8088)/superset/dashboard/ais/"
    Write-Ok "Superset : $url"
    Write-Ok "Grafana  : http://localhost:$(Get-Port 'PORT_GRAFANA' 3000)/d/ais-live"
    Open-Page $url
}

function Start-TempsReel {
    Test-Installation
    Write-Titre 'Temps réel : NiFi, Kafka, Spark Structured Streaming, Grafana'
    Stop-Autres @('nifi', 'kafka')
    Invoke-Docker @('compose', '--profile', 'ingest', 'up', '-d', '--wait', '--wait-timeout', '300', 'postgres', 'kafka', 'nifi', 'grafana')
    Invoke-Docker ($ComposeTout + @('stop', 'speed-layer'))
    Invoke-Docker @('compose', 'run', '--rm', '-T', 'tools', 'python', 'streaming/reset_live.py')
    # NiFi d'abord : recréer ses flux vide leurs files d'attente avant que Spark ne commence à écouter
    Invoke-Docker @('compose', 'run', '--rm', '-T', 'tools', 'python', 'docker/nifi/deploy_flow.py')
    Invoke-Docker @('compose', '--profile', 'ingest', 'up', '-d', '--force-recreate', 'speed-layer')

    Write-Host 'Attente de Spark Streaming...'
    $pret = $false
    for ($i = 0; $i -lt 60 -and -not $pret; $i++) {
        Start-Sleep -Seconds 5
        $pret = ([string](Get-Docker @('compose', 'logs', '--no-log-prefix', 'speed-layer'))) -match '\[speed\]'
    }
    if (-not $pret) { throw 'Spark Streaming n''a pas démarré : voir « docker compose logs speed-layer ».' }

    Invoke-Docker @('compose', 'run', '--rm', '-T', 'tools', 'python', 'streaming/make_replay.py', '--day', $Jour)
    $url = "http://localhost:$(Get-Port 'PORT_GRAFANA' 3000)/d/ais-live?refresh=10s"
    Write-Ok "Grafana : $url (les courbes avancent pendant 2 à 3 minutes)"
    Write-Ok "NiFi    : https://localhost:$(Get-Port 'PORT_NIFI' 8443)/nifi (certificat local : « Avancé » puis « Continuer »)"
    Open-Page $url
}

# Compare les deux chemins de l'architecture Lambda dans Gold. NiFi, Kafka et Spark Streaming sont arrêtés avant,
# pour laisser la mémoire au calcul : leurs résultats sont déjà dans le lac et dans PostgreSQL.
function Start-Reconciliation {
    Test-Installation
    Write-Titre 'Réconciliation du batch et du temps réel dans Gold'
    $actifs = [string](Get-Docker @('compose', 'ps', '--services', '--status', 'running')) -split "`n"
    if ($actifs -contains 'speed-layer') {
        # Rejeu terminé = plus aucune fenêtre modifiée depuis 45 s. Avec le flux réel, qui ne finit pas, on continue après 5 min.
        Write-Host 'Attente de la fin du rejeu...'
        $sql = "SELECT coalesce(max(updated_at) < now() - interval '45 seconds', false) FROM ais_gold.live_port_status"
        for ($i = 0; $i -lt 30; $i++) {
            if (([string](Get-Docker @('compose', 'exec', '-T', 'postgres', 'psql', '-U', 'ais', '-d', 'ais', '-tAc', $sql))).Trim() -eq 't') { break }
            Start-Sleep -Seconds 10
        }
    }
    Stop-Autres @()
    Invoke-Docker @('compose', '--profile', 'viz', 'up', '-d', '--wait', '--wait-timeout', '300', 'postgres', 'grafana')
    Invoke-Docker @('compose', 'run', '--rm', '-T', 'tools', 'python', '-W', 'ignore', '-m', 'ais.reconcile') 'La réconciliation a échoué.'
    $url = "http://localhost:$(Get-Port 'PORT_GRAFANA' 3000)/d/ais-live"
    Write-Ok "Grafana : $url (panneaux « Réconciliation », en bas de page)"
    Open-Page $url
}

function Start-Catalogue {
    Test-Installation
    Write-Titre 'Gouvernance : OpenMetadata'
    Stop-Autres @('openmetadata', 'opensearch')
    Invoke-Docker @('compose', '--profile', 'catalog', 'up', '-d') 'OpenMetadata n''a pas démarré : voir « docker compose logs openmetadata-init ».'
    Invoke-Docker @('compose', 'run', '--rm', '-T', 'tools', 'python', '-m', 'ais.catalog_publish')
    $url = "http://localhost:$(Get-Port 'PORT_OPENMETADATA' 8585)"
    Write-Ok "OpenMetadata : $url (compte admin@open-metadata.org, mot de passe : .\ais.cmd acces)"
    Open-Page $url
}

function Show-Acces {
    $r = Get-Reglages
    if ($r.Count -eq 0) { throw 'Pas encore de fichier .env : lance « .\ais.cmd installer ».' }
    Write-Titre 'Adresses et comptes'
    @(
        [pscustomobject]@{ Outil = 'Airflow'; Adresse = "http://localhost:$(Get-Port 'PORT_AIRFLOW' 8080)"; Compte = 'admin'; MotDePasse = $r['AIRFLOW_ADMIN_PASSWORD'] }
        [pscustomobject]@{ Outil = 'MLflow'; Adresse = "http://localhost:$(Get-Port 'PORT_MLFLOW' 5000)"; Compte = '-'; MotDePasse = '-' }
        [pscustomobject]@{ Outil = 'Superset'; Adresse = "http://localhost:$(Get-Port 'PORT_SUPERSET' 8088)"; Compte = 'admin'; MotDePasse = $r['SUPERSET_ADMIN_PASSWORD'] }
        [pscustomobject]@{ Outil = 'Grafana'; Adresse = "http://localhost:$(Get-Port 'PORT_GRAFANA' 3000)"; Compte = 'admin'; MotDePasse = $r['GRAFANA_PASSWORD'] }
        [pscustomobject]@{ Outil = 'NiFi'; Adresse = "https://localhost:$(Get-Port 'PORT_NIFI' 8443)/nifi"; Compte = 'admin'; MotDePasse = $r['NIFI_PASSWORD'] }
        [pscustomobject]@{ Outil = 'OpenMetadata'; Adresse = "http://localhost:$(Get-Port 'PORT_OPENMETADATA' 8585)"; Compte = 'admin@open-metadata.org'; MotDePasse = $r['OPENMETADATA_PASSWORD'] }
    ) | Format-Table -AutoSize | Out-String -Width 200 | Out-Host
}

function Show-Etat {
    Write-Titre 'Conteneurs'
    Invoke-Docker ($ComposeTout + @('ps', '--format', 'table {{.Service}}\t{{.Status}}'))
    $ids = Get-Docker ($ComposeTout + @('ps', '-q'))
    if ($ids) { Invoke-Docker (@('stats', '--no-stream', '--format', 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}') + ($ids -split "`n")) }
}

function Invoke-Test {
    Test-Installation
    Write-Titre 'Tests unitaires'
    Invoke-Docker @('compose', 'run', '--rm', '-T', 'tools', 'pytest', '-q', '-p', 'no:cacheprovider', 'tests') 'Des tests ont échoué.'
}

function Stop-Plateforme {
    Write-Titre 'Arrêt'
    Invoke-Docker ($ComposeTout + @('stop'))
    Write-Ok 'Tout est arrêté, les données sont conservées'
}

function Remove-Plateforme {
    Write-Attention 'Cela supprime les conteneurs et toutes les données calculées (lac Delta, MLflow, Superset, OpenMetadata).'
    Write-Host 'Le code, le fichier .env et le jeu de données du dossier landing sont conservés.'
    if ((Read-Host 'Taper SUPPRIMER pour confirmer') -cne 'SUPPRIMER') { Write-Host 'Rien n''a été supprimé.'; return }
    Invoke-Docker ($ComposeTout + @('down', '--volumes'))
    Write-Ok 'Conteneurs et données supprimés'
}

function Invoke-Action([string]$Nom) {
    switch ($Nom) {
        'verifier' { Test-Prerequis }
        'installer' { Install-Plateforme }
        'batch' { Start-Batch }
        'dashboards' { Start-Dashboard }
        'tempsreel' { Start-TempsReel }
        'reconcilier' { Start-Reconciliation }
        'catalogue' { Start-Catalogue }
        'tout' { Install-Plateforme; Start-Batch; Start-TempsReel; Start-Reconciliation; Start-Catalogue; Start-Dashboard; Show-Acces }
        'tests' { Invoke-Test }
        'etat' { Show-Etat }
        'acces' { Show-Acces }
        'arreter' { Stop-Plateforme }
        'supprimer' { Remove-Plateforme }
    }
}

function Show-Menu {
    $choix = [ordered]@{
        '1' = @('verifier', 'Vérifier le PC'); '2' = @('installer', 'Installer (une seule fois)')
        '3' = @('batch', 'Lancer la chaîne batch dans Airflow'); '4' = @('dashboards', 'Ouvrir Superset et Grafana')
        '5' = @('tempsreel', 'Lancer le temps réel NiFi et Kafka'); '6' = @('catalogue', 'Ouvrir le catalogue OpenMetadata')
        '7' = @('acces', 'Adresses et mots de passe'); '8' = @('etat', 'État et mémoire'); '9' = @('arreter', 'Tout arrêter')
        '10' = @('reconcilier', 'Comparer le batch et le temps réel dans Gold (après 5)')
    }
    while ($true) {
        Write-Titre 'Plateforme AIS'
        foreach ($k in $choix.Keys) { Write-Host "  $k. $($choix[$k][1])" }
        Write-Host '  0. Quitter'
        $rep = (Read-Host 'Ton choix').Trim()
        if ($rep -eq '0') { return }
        if (-not $choix.Contains($rep)) { Write-Attention 'Choix inconnu'; continue }
        try { Invoke-Action $choix[$rep][0] } catch { Write-Host "[ERREUR] $($_.Exception.Message)" -ForegroundColor Red }
    }
}

try {
    if ($Action -eq 'menu') { Show-Menu } else { Invoke-Action $Action }
}
catch {
    Write-Host "[ERREUR] $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
