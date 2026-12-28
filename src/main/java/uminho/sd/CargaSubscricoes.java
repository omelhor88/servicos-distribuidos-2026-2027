package uminho.sd;

import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Ensaio da funcionalidade 3.1: subscritores concorrentes devem receber vagas
 * pela ordem de chegada registada pelo servidor.
 */
public class CargaSubscricoes {
    public static void main(String[] args) throws Exception {
        if(args.length<6){
            System.out.println("Uso: CargaSubscricoes <cantina> <AAAA-MM-DD> <almoco|jantar> <numero_subscritores> <saldo_centimos> <preco_centimos>");
            return;
        }
        String reg=Util.REGISTO_POR_OMISSAO;
        String sufixo=Long.toString(System.currentTimeMillis());
        String cantina=args[0]+"-fifo-"+sufixo,dia=args[1],ref=args[2];
        int n=Integer.parseInt(args[3]);
        long saldoInicial=Long.parseLong(args[4]),preco=Long.parseLong(args[5]);
        if(n<2||n>100||saldoInicial<preco||preco<=0)
            throw new IllegalArgumentException("Usa 2 a 100 subscritores, saldo >= preco e preco > 0.");

        String enderecoEmentas=Util.resolver(reg,"ementas");
        String enderecoContas=Util.resolver(reg,"contas");
        String enderecoMarcacoes=Util.resolver(reg,"marcacoes");
        ManagedChannel ce=Util.canal(enderecoEmentas),cc=Util.canal(enderecoContas),cm=Util.canal(enderecoMarcacoes);
        Map<String,ManagedChannel> canais=new ConcurrentHashMap<>();
        Map<String,Long> ordens=new ConcurrentHashMap<>();
        Map<String,EventoSubscricao> resultados=new ConcurrentHashMap<>();
        Map<String,CountDownLatch> reservas=new ConcurrentHashMap<>();
        AtomicReference<Throwable> erro=new AtomicReference<>();
        String dono="fifo_dono_"+sufixo;
        List<String> utilizadores=new ArrayList<>();
        CountDownLatch inicio=new CountDownLatch(1),registados=new CountDownLatch(n);
        ExecutorService pool=Executors.newFixedThreadPool(Math.min(n,100));

        try{
            OperacaoReply refeicao=EmentasGrpc.newBlockingStub(ce).adicionarRefeicao(
                RefeicaoRequest.newBuilder().setCantina(cantina).setDia(dia).setRefeicao(ref)
                    .setPratoId("p1").setPrato("Prato de teste").setPrecoCentimos(preco).build());
            if(!refeicao.getSucesso())throw new IllegalStateException(refeicao.getMensagem());
            OperacaoMarcacaoReply capacidade=MarcacoesGrpc.newBlockingStub(cm).definirCapacidade(
                CapacidadeRequest.newBuilder().setCantina(cantina).setDia(dia).setRefeicao(ref).setPratoId("p1").setCapacidade(1).build());
            if(!capacidade.getSucesso())throw new IllegalStateException(capacidade.getMensagem());

            ContaReply contaDono=ContasGrpc.newBlockingStub(cc).criarConta(
                CriarContaRequest.newBuilder().setUtilizador(dono).setSaldoInicialCentimos(saldoInicial).build());
            if(!contaDono.getSucesso())throw new IllegalStateException(contaDono.getMensagem());
            for(int i=0;i<n;i++){
                String u="fifo_user_"+sufixo+"_"+i;
                utilizadores.add(u);
                reservas.put(u,new CountDownLatch(1));
                ContaReply conta=ContasGrpc.newBlockingStub(cc).criarConta(
                    CriarContaRequest.newBuilder().setUtilizador(u).setSaldoInicialCentimos(saldoInicial).build());
                if(!conta.getSucesso())throw new IllegalStateException(conta.getMensagem());
            }

            MarcarReply primeira=MarcacoesGrpc.newBlockingStub(cm).marcar(MarcarRequest.newBuilder()
                .setPedidoId("fifo_ocupacao_"+sufixo).setUtilizador(dono).setCantina(cantina).setDia(dia).setRefeicao(ref).setPratoId("p1").build());
            if(!primeira.getSucesso())throw new IllegalStateException("Nao foi possivel ocupar a vaga inicial: "+primeira.getMensagem());

            for(String u:utilizadores){
                pool.submit(()->{
                    try{
                        inicio.await();
                        ManagedChannel canal=Util.canal(enderecoMarcacoes);
                        canais.put(u,canal);
                        SubscreverRequest pedido=SubscreverRequest.newBuilder().setPedidoId("fifo_pedido_"+u)
                            .setUtilizador(u).setCantina(cantina).setDia(dia).setRefeicao(ref).setPratoId("p1").setPrazoSegundos(60).build();
                        MarcacoesGrpc.newStub(canal).subscrever(pedido,new StreamObserver<EventoSubscricao>() {
                            @Override public void onNext(EventoSubscricao e){
                                if(e.getTipo().equals("SUBSCRICAO_REGISTADA")){
                                    ordens.put(u,e.getOrdemChegada());
                                    registados.countDown();
                                }else if(e.getTipo().equals("RESERVA_CONFIRMADA")
                                    ||e.getTipo().equals("RESERVA_RECUSADA")
                                    ||e.getTipo().equals("RESULTADO_DESCONHECIDO")){
                                    resultados.put(u,e);
                                    reservas.get(u).countDown();
                                }
                            }
                            @Override public void onError(Throwable t){
                                erro.compareAndSet(null,t);
                                registados.countDown();
                                reservas.get(u).countDown();
                            }
                            @Override public void onCompleted(){ }
                        });
                    }catch(Throwable t){
                        erro.compareAndSet(null,t);
                        registados.countDown();
                        reservas.get(u).countDown();
                    }
                });
            }
            inicio.countDown();
            pool.shutdown();
            if(!pool.awaitTermination(15,TimeUnit.SECONDS))throw new IllegalStateException("Clientes nao iniciaram a subscricao a tempo.");
            if(!registados.await(15,TimeUnit.SECONDS))throw new IllegalStateException("Nem todos os clientes confirmaram a subscricao.");
            if(erro.get()!=null)throw new IllegalStateException("Erro numa subscricao",erro.get());

            List<String> ordemEsperada=new ArrayList<>(utilizadores);
            ordemEsperada.sort(Comparator.comparingLong(ordens::get));
            System.out.println("Ordem de chegada atribuida pelo servidor:");
            for(int i=0;i<ordemEsperada.size();i++)
                System.out.println((i+1)+". "+ordemEsperada.get(i)+" (ordem "+ordens.get(ordemEsperada.get(i))+")");

            String marcacaoAtual="fifo_ocupacao_"+sufixo;
            MarcacoesGrpc.newBlockingStub(cm).cancelar(CancelarRequest.newBuilder()
                .setMarcacaoId(marcacaoAtual).setPedidoId("cancelar:"+marcacaoAtual).build());

            for(int i=0;i<ordemEsperada.size();i++){
                String esperado=ordemEsperada.get(i);
                if(!reservas.get(esperado).await(15,TimeUnit.SECONDS))
                    throw new IllegalStateException("Timeout a aguardar atribuicao de "+esperado);
                EventoSubscricao evento=resultados.get(esperado);
                if(evento==null||!evento.getTipo().equals("RESERVA_CONFIRMADA"))
                    throw new IllegalStateException("A ordem FIFO falhou para "+esperado+": "+(evento==null?"sem evento":evento.getTipo()+" "+evento.getMensagem()));
                if(!evento.getPedidoId().equals("fifo_pedido_"+esperado))
                    throw new IllegalStateException("O pedido atribuido nao corresponde ao subscritor esperado.");
                System.out.println("Vaga "+(i+1)+" atribuida a "+esperado+" (ordem "+evento.getOrdemChegada()+", evento "+evento.getSequencia()+").");

                if(i<ordemEsperada.size()-1){
                    marcacaoAtual=evento.getMarcacaoId();
                    OperacaoMarcacaoReply cancel=MarcacoesGrpc.newBlockingStub(cm).cancelar(
                        CancelarRequest.newBuilder().setMarcacaoId(marcacaoAtual).setPedidoId("cancelar:"+marcacaoAtual).build());
                    if(!cancel.getSucesso())throw new IllegalStateException(cancel.getMensagem());
                }
            }

            ListarMarcacoesReply lista=MarcacoesGrpc.newBlockingStub(cm).listar(
                ListarMarcacoesRequest.newBuilder().setCantina(cantina).setDia(dia).setRefeicao(ref).setPratoId("p1").build());
            if(lista.getOcupados()!=1||lista.getCapacidade()!=1)
                throw new IllegalStateException("Ocupacao final incorreta: "+lista.getOcupados()+"/"+lista.getCapacidade());
            String ultimo=ordemEsperada.get(ordemEsperada.size()-1);
            ConsultarSaldoReply saldoFinal=ContasGrpc.newBlockingStub(cc).consultarSaldo(
                ConsultarSaldoRequest.newBuilder().setUtilizador(ultimo).build());
            if(saldoFinal.getSaldoCentimos()!=saldoInicial-preco)
                throw new IllegalStateException("Debito final nao corresponde a uma unica marcacao.");
            System.out.println("RESULTADO: FIFO confirmado; todos os "+n+" subscritores receberam a vaga pela ordem registada.");
        }finally{
            pool.shutdownNow();
            canais.values().forEach(Util::pararCanal);
            Util.pararCanal(ce);Util.pararCanal(cc);Util.pararCanal(cm);
        }
    }
}