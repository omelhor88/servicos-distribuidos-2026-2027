# Sistema de marcação de refeições — Serviços Distribuídos 2026/2027

Implementação em **Java 17 + Maven + gRPC**, seguindo as versões e a organização dos exemplos `grpc-guiao5` e `grpc-falhas-g7` disponibilizados nas aulas.

## Arquitetura

Quatro processos independentes:

| Processo | Porto por omissão | Estado |
|---|---:|---|
| `RegistoServer` | 50051 | Nome lógico → endereço gRPC |
| `EmentasServer` | 50052 | Refeições, pratos, cantinas, dias e preços |
| `ContasServer` | 50053 | Saldos e operações monetárias |
| `MarcacoesServer` | 50054 | Capacidades, marcações e subscrições FIFO |

Cada serviço mantém o seu estado na sua própria memória. Não existem mapas, ficheiros ou bases de dados partilhados. A descoberta é feita pelo serviço de registo; o único endereço conhecido por omissão pelos processos é o do registo (`localhost:50051`), definido uma única vez em `Util.REGISTO_POR_OMISSAO`. O Cliente e o gerador de carga usam esse valor automaticamente, sem o pedir nos argumentos. Os restantes serviços são descobertos pelo nome lógico através do registo.

Os contratos gRPC estão em `src/main/proto`. O Maven gera as classes Java durante a compilação.

## Requisitos e decisões

- **Gestão de ementas:** o serviço de Ementas é responsável por registar as refeições disponíveis para marcação. Cada entrada identifica a cantina, o dia, o tipo de refeição (almoço ou jantar), o prato e o preço em cêntimos. O serviço rejeita tipos de refeição diferentes de almoço/jantar e não aceita um prato vazio.
- **Capacidade:** `ReentrantLock` protege capacidade e ocupação. O lugar é reservado antes do débito; reservas pendentes também ocupam lugar.
- **Saldo não negativo:** o serviço de Contas verifica e altera o saldo dentro da mesma secção crítica.
- **Idempotência:** cada débito/crédito tem `operacao_id`; cada marcação tem `pedido_id`. Os resultados dos movimentos são guardados no serviço de Contas e repetidos sem voltar a alterar o saldo.
- **Débito sem marcação:** Marcações só pede o débito depois de reservar um lugar. Se a chamada a Contas terminar por timeout, o lugar fica `PENDENTE` e não é libertado: a resposta pode ter-se perdido depois de o débito ter sido aplicado. O cliente deve repetir o mesmo `pedido_id`.
- **Cancelamento:** o reembolso é idempotente. O lugar só é libertado depois de Contas confirmar o crédito.
- **Subscrição (funcionalidade 3.1):** o cliente abre um stream gRPC para uma refeição esgotada. O servidor guarda o stream numa fila FIFO e a chamada regressa sem manter uma thread bloqueada por subscritor. Quando um lugar fica livre, Marcações reserva-o ao primeiro subscritor, executa o débito e envia-lhe uma notificação; os restantes recebem o evento e continuam na fila.
- **Ordem e notificações:** a fila e os números de chegada são protegidos pelo mesmo lock. Um executor único serializa os débitos e os envios de eventos, evitando chamadas concorrentes no mesmo stream.
- **Concorrência:** os locks protegem apenas o estado local de cada serviço. As chamadas gRPC a outros serviços são feitas sem manter o lock local.

> **Limitação:** como o enunciado exige estado em memória e esta versão não usa replicação nem armazenamento durável, a terminação abrupta de um processo perde o estado que esse processo mantinha. Esta versão trata alguns timeouts e repetições sem duplicar movimentos, mas não recupera dados após perda total da memória de um serviço. A tolerância a falhas de componentes (funcionalidade 3.2) não está incluída. A funcionalidade avançada escolhida é a 3.1.

## Requisitos

- JDK 17 instalado.
- Maven instalado.
- IntelliJ IDEA com o projeto aberto como projeto Maven.
- A primeira compilação necessita de acesso à Internet para descarregar dependências.

## Compilar

No terminal integrado do IntelliJ, na pasta raiz do projeto:

```powershell
mvn clean compile
```

O Maven gera as classes Java dos ficheiros `.proto` e compila o projeto. Espera por `BUILD SUCCESS` antes de iniciar os servidores.

## Arrancar os serviços no IntelliJ IDEA

Cria uma configuração do tipo **Application** para cada classe principal. Deixa **Program arguments** vazio em todos os quatro servidores:

| Nome da configuração | Main class | Program arguments |
|---|---|---|
| RegistoServer | `uminho.sd.RegistoServer` | vazio |
| EmentasServer | `uminho.sd.EmentasServer` | vazio |
| ContasServer | `uminho.sd.ContasServer` | vazio |
| MarcacoesServer | `uminho.sd.MarcacoesServer` | vazio |

Executa pela ordem: RegistoServer, EmentasServer, ContasServer e MarcacoesServer. Mantém os quatro processos em execução.

## Configuração do Cliente

Cria uma configuração **Application** com:

- **Main class:** `uminho.sd.Cliente`
- **Program arguments:** os argumentos da operação, sem endereço do registo.

Exemplos de argumentos:

| Operação | Program arguments |
|---|---|
| Listar serviços | `servicos` |
| Criar conta | `criar-conta ana 2000` |
| Adicionar almoço | `ementa Gualtar 2027-01-05 almoco "Frango assado com arroz" 450` |
| Adicionar jantar | `ementa Gualtar 2027-01-05 jantar "Massa à bolonhesa" 500` |\n| Consultar ementa do dia | `ementas Gualtar 2027-01-05` |
| Definir dois lugares | `capacidade Gualtar 2027-01-05 almoco 2` |
| Marcar refeição | `marcar pedido-001 ana Gualtar 2027-01-05 almoco` |
| Listar marcações | `listar Gualtar 2027-01-05 almoco` |
| Consultar saldo | `saldo ana` |
| Cancelar marcação | `cancelar pedido-001` |
| Subscrever refeição esgotada | `subscrever pedido-002 bruno Gualtar 2027-01-05 almoco 60` |

O comando `ementa` recebe cantina, data, tipo de refeição, prato e preço. O comando `ementas` lista os pratos e preços registados para a cantina e dia indicados. O prato deve ser passado como um único argumento; no IntelliJ, coloca-o entre aspas se tiver espaços. Os tipos aceites são `almoco`, `almoço` e `jantar`. Os valores monetários são indicados em **cêntimos** (450 significa 4,50 €). A data usa o formato `AAAA-MM-DD`.

O comando `subscrever` mantém o cliente ligado ao stream sem bloquear uma thread do servidor. O último argumento é o prazo máximo em segundos (opcional; por omissão, 60). Quando o prazo expira, o servidor remove a subscrição e envia `PRAZO_EXPIRADO`. Também podes cancelar a subscrição interrompendo a configuração no IntelliJ. O comando `marcar` é uma tentativa imediata; para esperar por uma refeição esgotada, usa `subscrever`.

## Gerador de carga

Cria outra configuração **Application** com:

- **Main class:** `uminho.sd.Carga`
- **Program arguments:**

```text
CantinaTeste 2027-01-05 almoco 10 50 2000 450
```

O gerador cria uma ementa com o prato de teste e capacidade próprias para o ensaio, cria uma conta por cliente e lança pedidos em paralelo. No fim verifica capacidade, saldos não negativos, correspondência entre débitos e marcações confirmadas e repetição do mesmo pedido.

Argumentos: `cantina dia almoco|jantar capacidade numero_clientes saldo_inicial_centimos preco_centimos`.

## Ensaio da funcionalidade 3.1 — ordem FIFO

Cria uma configuração **Application** adicional:

- **Main class:** `uminho.sd.CargaSubscricoes`
- **Program arguments:**

```text
CantinaTeste 2027-01-05 almoco 5 2000 450
```

O ensaio ocupa inicialmente a única vaga e lança cinco subscrições concorrentes. Regista a ordem atribuída pelo servidor, cancela sucessivamente as marcações e verifica que cada vaga é atribuída ao subscritor seguinte nessa ordem. A refeição de teste é registada com um prato de teste.

Argumentos: `cantina dia almoco|jantar numero_subscritores saldo_inicial_centimos preco_centimos`.

## Estrutura

```text
src/main/java/uminho/sd/
  RegistoServer.java
  EmentasServer.java
  ContasServer.java
  MarcacoesServer.java
  Cliente.java
  Carga.java
  CargaSubscricoes.java
  Util.java
src/main/proto/
  registo.proto
  ementas.proto
  contas.proto
  marcacoes.proto
```