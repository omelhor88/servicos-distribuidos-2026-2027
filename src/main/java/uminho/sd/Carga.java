package uminho.sd;

import io.grpc.ManagedChannel;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Lanca clientes concorrentes e verifica os invariantes no fim de cada ensaio. */
public class Carga {
    public static void main(String[] args)throws Exception{
        if(args.length<7){System.out.println("Uso: Carga <cantina> <AAAA-MM-DD> <almoco|jantar> <capacidade> <clientes> <saldo_centimos> <preco_centimos>");return;}
        String[] a=new String[args.length+1];
        a[0]=Util.REGISTO_POR_OMISSAO;
        System.arraycopy(args,0,a,1,args.length);
        String reg=a[0],cantina=a[1],dia=a[2],ref=a[3];int cap=Integer.parseInt(a[4]),n=Integer.parseInt(a[5]);
        long saldoInicial=Long.parseLong(a[6]),preco=Long.parseLong(a[7]);
        if(cap<0||n<=0||saldoInicial<0||preco<=0)throw new IllegalArgumentException("Parametros invalidos");
        String sufixo=Long.toString(System.currentTimeMillis()),cantinaTeste=cantina+"-carga-"+sufixo;
        String e=Util.resolver(reg,"ementas"),c=Util.resolver(reg,"contas"),m=Util.resolver(reg,"marcacoes");
        ManagedChannel ce=Util.canal(e),cc=Util.canal(c),cm=Util.canal(m);
        try{
            OperacaoReply er=EmentasGrpc.newBlockingStub(ce).adicionarRefeicao(RefeicaoRequest.newBuilder()
                .setCantina(cantinaTeste).setDia(dia).setRefeicao(ref).setPratoId("p1").setPrato("Prato de teste").setPrecoCentimos(preco).build());
            if(!er.getSucesso())throw new IllegalStateException(er.getMensagem());
            OperacaoMarcacaoReply cr=MarcacoesGrpc.newBlockingStub(cm).definirCapacidade(CapacidadeRequest.newBuilder().setCantina(cantinaTeste).setDia(dia).setRefeicao(ref).setPratoId("p1").setCapacidade(cap).build());
            if(!cr.getSucesso())throw new IllegalStateException(cr.getMensagem());
            List<String> users=new ArrayList<>();
            for(int i=0;i<n;i++){String u="carga_"+sufixo+"_"+i;users.add(u);
                ContaReply x=ContasGrpc.newBlockingStub(cc).criarConta(CriarContaRequest.newBuilder().setUtilizador(u).setSaldoInicialCentimos(saldoInicial).build());
                if(!x.getSucesso())throw new IllegalStateException(x.getMensagem());}
            AtomicInteger ok=new AtomicInteger(),falhas=new AtomicInteger();AtomicReference<Throwable> erro=new AtomicReference<>();
            CountDownLatch inicio=new CountDownLatch(1),fim=new CountDownLatch(n);ExecutorService pool=Executors.newFixedThreadPool(Math.min(n,100));
            for(int i=0;i<n;i++){final int ix=i;pool.submit(()->{ManagedChannel canal=null;try{
                inicio.await();canal=Util.canal(m);
                MarcarReply r=MarcacoesGrpc.newBlockingStub(canal).withDeadlineAfter(15,TimeUnit.SECONDS).marcar(MarcarRequest.newBuilder()
                    .setPedidoId("carga_"+sufixo+"_pedido_"+ix).setUtilizador(users.get(ix)).setCantina(cantinaTeste).setDia(dia).setRefeicao(ref).setPratoId("p1").build());
                if(r.getSucesso())ok.incrementAndGet();else falhas.incrementAndGet();
            }catch(Throwable t){erro.compareAndSet(null,t);falhas.incrementAndGet();}finally{Util.pararCanal(canal);fim.countDown();}});}
            long t0=System.currentTimeMillis();inicio.countDown();if(!fim.await(60,TimeUnit.SECONDS))throw new IllegalStateException("Ensaio excedeu 60 segundos");
            pool.shutdownNow();long duracao=System.currentTimeMillis()-t0;
            ListarMarcacoesReply lista=MarcacoesGrpc.newBlockingStub(cm).listar(ListarMarcacoesRequest.newBuilder().setCantina(cantinaTeste).setDia(dia).setRefeicao(ref).setPratoId("p1").build());
            int confirmadas=0;Map<String,String> estado=new HashMap<>();MarcacaoInfo primeira=null;
            for(MarcacaoInfo x:lista.getMarcacoesList()){if(x.getEstado().equals("CONFIRMADA")){confirmadas++;if(primeira==null)primeira=x;}estado.put(x.getUtilizador(),x.getEstado());}
            List<String> violacoes=new ArrayList<>();
            if(lista.getOcupados()>lista.getCapacidade())violacoes.add("capacidade excedida");
            if(confirmadas>cap)violacoes.add("confirmadas excedem capacidade");
            if(confirmadas!=ok.get())violacoes.add("respostas de sucesso diferem das marcacoes confirmadas");
            // Repetir uma marcacao confirmada com o mesmo ID nao pode provocar novo debito.
            if(primeira!=null){
                ConsultarSaldoReply antes=ContasGrpc.newBlockingStub(cc).consultarSaldo(ConsultarSaldoRequest.newBuilder().setUtilizador(primeira.getUtilizador()).build());
                String id="carga_"+sufixo+"_pedido_"+users.indexOf(primeira.getUtilizador());
                MarcarReply repetida=MarcacoesGrpc.newBlockingStub(cm).marcar(MarcarRequest.newBuilder().setPedidoId(id).setUtilizador(primeira.getUtilizador())
                    .setCantina(cantinaTeste).setDia(dia).setRefeicao(ref).setPratoId("p1").build());
                ConsultarSaldoReply depois=ContasGrpc.newBlockingStub(cc).consultarSaldo(ConsultarSaldoRequest.newBuilder().setUtilizador(primeira.getUtilizador()).build());
                if(!repetida.getSucesso()||antes.getSaldoCentimos()!=depois.getSaldoCentimos())violacoes.add("repeticao do pedido alterou o saldo");
            }
            for(String u:users){
                ConsultarSaldoReply s=ContasGrpc.newBlockingStub(cc).consultarSaldo(ConsultarSaldoRequest.newBuilder().setUtilizador(u).build());
                if(!s.getEncontrada()||s.getSaldoCentimos()<0)violacoes.add("saldo inexistente/negativo: "+u);
                boolean debitado=s.getSaldoCentimos()<saldoInicial,temReserva="CONFIRMADA".equals(estado.get(u));
                if(debitado!=temReserva)violacoes.add("debito sem marcacao confirmada (ou vice-versa): "+u);
            }
            System.out.println("--- RESULTADO DO ENSAIO ---");
            System.out.println("Clientes: "+n+" | capacidade: "+cap+" | confirmadas: "+ok+" | recusadas: "+falhas);
            System.out.println("Ocupacao final: "+lista.getOcupados()+"/"+lista.getCapacidade()+" | duracao: "+duracao+" ms");
            if(erro.get()!=null)System.out.println("Aviso de comunicacao: "+Util.mensagemErro(erro.get()));
            if(violacoes.isEmpty())System.out.println("RESULTADO: nenhum invariante violado no ensaio.");
            else{System.out.println("RESULTADO: FORAM DETETADAS VIOLACOES:");violacoes.forEach(v->System.out.println(" - "+v));System.exit(2);}
        }finally{Util.pararCanal(ce);Util.pararCanal(cc);Util.pararCanal(cm);}
    }
}