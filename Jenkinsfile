pipeline {
    agent { label 'windows' }
    options { skipDefaultCheckout(); disableConcurrentBuilds(); timestamps() }
    stages {
        stage('Checkout') { steps { checkout scm; bat 'git rev-parse HEAD' } }
        stage('Restore') { steps { bat 'dotnet restore LibrarySystem/Server/Server.csproj'; bat 'dotnet restore LibrarySystem/Client/Client.csproj'; bat 'dotnet restore LibrarySystem/tests/PubSub.Tests/PubSub.Tests.csproj' } }
        stage('Build') { steps { bat 'dotnet build LibrarySystem/Server/Server.csproj -c Release --no-restore'; bat 'dotnet build LibrarySystem/Client/Client.csproj -c Release --no-restore'; bat 'dotnet build LibrarySystem/tests/PubSub.Tests/PubSub.Tests.csproj -c Release --no-restore' } }
        stage('Test') {
            steps {
                bat 'dotnet test LibrarySystem/tests/PubSub.Tests/PubSub.Tests.csproj -c Release --no-build --logger "trx;LogFileName=unit-results.trx"'
                bat 'python -m venv .venv-ci'
                bat '.venv-ci\\Scripts\\python.exe -m pip install pytest'
                withCredentials([string(credentialsId: 'library-test-sql-password', variable: 'MSSQL_SA_PASSWORD')]) {
                    powershell 'ci/run-tests.ps1'
                }
            }
        }
        stage('Package') { steps { bat 'docker build -t library-server:%BUILD_NUMBER% LibrarySystem/Server' } }
        stage('Deploy') {
            steps {
                bat 'kubectl set image deployment/library-server server=library-server:%BUILD_NUMBER%'
                bat 'kubectl rollout status deployment/library-server --timeout=5m'
                bat 'kubectl get deployment library-server -o wide'
            }
        }
    }
    post {
        always {
            junit allowEmptyResults: true, testResults: 'integration-results.xml'
            archiveArtifacts allowEmptyArchive: true, artifacts: 'integration-results.xml,test-environment.log,LibrarySystem/tests/PubSub.Tests/TestResults/*.trx'
        }
    }
}
