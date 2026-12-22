@echo off
REM Executar na raiz do projeto, depois de compilar com mvn clean compile.
start "Registo" cmd /k mvn exec:java -Dexec.mainClass=uminho.sd.RegistoServer
timeout /t 2 /nobreak >nul
start "Ementas" cmd /k mvn exec:java -Dexec.mainClass=uminho.sd.EmentasServer
start "Contas" cmd /k mvn exec:java -Dexec.mainClass=uminho.sd.ContasServer
timeout /t 2 /nobreak >nul
start "Marcacoes" cmd /k mvn exec:java -Dexec.mainClass=uminho.sd.MarcacoesServer
