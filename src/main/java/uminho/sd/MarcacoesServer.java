package uminho.sd;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Gere capacidades e marcacoes. O lock protege capacidade, fila de espera e estados.
 * Nunca se mantem o lock durante uma chamada gRPC a outro servico.
 */
public class MarcacoesServer {
    public static void main(String[] args) throws Exception {
        String registo=args.length>0?args[0]:Util.REGISTO_POR_OMISSAO;
        int porto=args.length>1?Integer.parseInt(args[1]):50054;
        String ementas=Util.resolver(registo,"ementas");
        String contas=Util.resolver(registo,"contas");
        Server servidor=ServerBuilder.forPort(porto).addService(new ServicoMarcacoes(ementas,contas)).build();
        servidor.start();Util.registar(registo,"marcacoes","localhost:"+porto);
        System.out.println("[marcacoes] registado e a escutar em localhost:"+porto);
        servidor.awaitTermination();
    }

    static class ServicoMarcacoes extends MarcacoesGrpc.MarcacoesImplBase {
        private final Lock lock=new ReentrantLock();
        private final Condition alteracao=lock.newCondition();
        private final Map<String,Integer> capacidades=new HashMap<>(), ocupados=new HashMap<>();
        private final Map<String,Marcacao> marcacoes=new HashMap<>();
        private final Map<String,Queue<String>> espera=new HashMap<>();
        private final Set<String> pedidosEmEspera=new HashSet<>();
        private final ManagedChannel canalEmentas,canalContas;
        private final EmentasGrpc.EmentasBlockingStub ementas;
        private final ContasGrpc.ContasBlockingStub contas;

        ServicoMarcacoes(String enderecoEmentas,String enderecoContas) {
            canalEmentas=Util.canal(enderecoEmentas);canalContas=Util.canal(enderecoContas);
            ementas=EmentasGrpc.newBlockingStub(canalEmentas);
            contas=ContasGrpc.newBlockingStub(canalContas);
        }

        @Override public void definirCapacidade(CapacidadeRequest p,StreamObserver<OperacaoMarcacaoReply> r) {
            String k=Util.chave(p.getCantina(),p.getDia(),p.getRefeicao());
            boolean ok=!p.getCantina().isBlank()&&!p.getDia().isBlank()&&!p.getRefeicao().isBlank()&&p.getCapacidade()>=0;
            String msg=ok?"Capacidade definida":"Dados invalidos";
            lock.lock();try{
                int ocupacao=ocupados.getOrDefault(k,0);
                if(ok&&p.getCapacidade()<ocupacao){ok=false;msg="A capacidade nao pode ser inferior aos lugares ocupados";}
                if(ok){capacidades.put(k,p.getCapacidade());ocupados.putIfAbsent(k,0);espera.putIfAbsent(k,new ArrayDeque<>());alteracao.signalAll();}
            }finally{lock.unlock();}
            responder(r,ok,msg);
        }

        @Override public void marcar(MarcarRequest p,StreamObserver<MarcarReply> r) {
            if(p.getPedidoId().isBlank()||p.getUtilizador().isBlank()){r.onNext(falha("pedido_id e utilizador sao obrigatorios"));r.onCompleted();return;}
            ConsultarRefeicaoReply refeicao;
            try{
                refeicao=ementas.withDeadlineAfter(4,TimeUnit.SECONDS).consultarRefeicao(
                    ConsultarRefeicaoRequest.newBuilder().setCantina(p.getCantina()).setDia(p.getDia()).setRefeicao(p.getRefeicao()).build());
            }catch(StatusRuntimeException e){r.onNext(falha("Nao foi possivel consultar Ementas: "+Util.mensagemErro(e)));r.onCompleted();return;}
            if(!refeicao.getEncontrada()){r.onNext(falha("A refeicao nao existe na ementa"));r.onCompleted();return;}

            String chave=Util.chave(p.getCantina(),p.getDia(),p.getRefeicao());
            String erro=reservarLugar(p,chave,refeicao.getPrecoCentimos());
            if(erro!=null){r.onNext(falha(erro));r.onCompleted();return;}
            Marcacao m;lock.lock();try{m=marcacoes.get(p.getPedidoId());}finally{lock.unlock();}

            // O mesmo ID e reutilizado nas repeticoes. Contas devolve o resultado ja registado.
            try{
                ContaReply debito=contas.withDeadlineAfter(5,TimeUnit.SECONDS).debitar(MovimentoRequest.newBuilder()
                    .setUtilizador(m.utilizador).setValorCentimos(m.preco).setOperacaoId("debito-marcacao:"+m.id).build());
                if(!debito.getSucesso()){libertarReserva(m.id);r.onNext(falha("Marcacao recusada: "+debito.getMensagem()));r.onCompleted();return;}
                lock.lock();try{m.estado="CONFIRMADA";alteracao.signalAll();}finally{lock.unlock();}
                r.onNext(sucesso(m,"Marcacao confirmada e refeicao debitada"));r.onCompleted();
            }catch(StatusRuntimeException e){
                // Nao libertar o lugar: a operacao pode ter sido aplicada e so a resposta se perdeu.
                // Repetir o mesmo pedido_id permite concluir sem um segundo debito.
                r.onNext(MarcarReply.newBuilder().setSucesso(false).setMensagem("Resultado do debito desconhecido; repita o mesmo pedido_id: "+Util.mensagemErro(e))
                    .setMarcacaoId(m.id).setEstado(m.estado).setPrecoCentimos(m.preco).build());r.onCompleted();
            }
        }

        /** Reserva capacidade antes do debito. Reservas pendentes tambem ocupam lugar. */
        private String reservarLugar(MarcarRequest p,String chave,long preco) {
            long prazo=System.nanoTime()+TimeUnit.SECONDS.toNanos(Math.max(0,p.getEsperaSegundos()));
            lock.lock();try{
                Marcacao existente=marcacoes.get(p.getPedidoId());
                if(existente!=null){
                    if(!existente.utilizador.equals(p.getUtilizador())||!existente.chave.equals(chave))return "pedido_id ja utilizado para outra marcacao";
                    if(existente.estado.equals("CONFIRMADA")||existente.estado.equals("PENDENTE"))return null;
                    return "Este pedido foi cancelado";
                }
                if(!capacidades.containsKey(chave))return "A capacidade desta refeicao ainda nao foi configurada";
                espera.putIfAbsent(chave,new ArrayDeque<>());
                Queue<String> fila=espera.get(chave);
                if(ocupados.getOrDefault(chave,0)>=capacidades.get(chave)){
                    if(p.getEsperaSegundos()<=0)return "Refeicao esgotada";
                    if(pedidosEmEspera.contains(p.getPedidoId()))return "Este pedido_id ja esta na lista de espera";
                    pedidosEmEspera.add(p.getPedidoId());fila.add(p.getPedidoId());
                    while(true){
                        boolean primeiro=p.getPedidoId().equals(fila.peek());
                        boolean lugar=ocupados.getOrDefault(chave,0)<capacidades.get(chave);
                        long restante=prazo-System.nanoTime();
                        if(primeiro&&lugar){fila.poll();pedidosEmEspera.remove(p.getPedidoId());break;}
                        if(restante<=0){fila.remove(p.getPedidoId());pedidosEmEspera.remove(p.getPedidoId());alteracao.signalAll();return "Prazo de espera expirou";}
                        try{alteracao.awaitNanos(restante);}catch(InterruptedException e){
                            fila.remove(p.getPedidoId());pedidosEmEspera.remove(p.getPedidoId());alteracao.signalAll();
                            Thread.currentThread().interrupt();return "Espera interrompida";
                        }
                    }
                }
                ocupados.put(chave,ocupados.getOrDefault(chave,0)+1);
                marcacoes.put(p.getPedidoId(),new Marcacao(p.getPedidoId(),p.getUtilizador(),p.getCantina(),p.getDia(),p.getRefeicao(),chave,preco,"PENDENTE"));
                return null;
            }finally{lock.unlock();}
        }

        private void libertarReserva(String id) {
            lock.lock();try{
                Marcacao m=marcacoes.get(id);
                if(m!=null&&m.estado.equals("PENDENTE")){
                    ocupados.put(m.chave,Math.max(0,ocupados.getOrDefault(m.chave,0)-1));
                    marcacoes.remove(id);alteracao.signalAll();
                }
            }finally{lock.unlock();}
        }

        @Override public void cancelar(CancelarRequest p,StreamObserver<OperacaoMarcacaoReply> r) {
            Marcacao m;lock.lock();try{m=marcacoes.get(p.getMarcacaoId());}finally{lock.unlock();}
            if(m==null){responder(r,false,"Marcacao inexistente");return;}
            if(m.estado.equals("CANCELADA")){responder(r,true,"Marcacao ja estava cancelada");return;}
            if(!m.estado.equals("CONFIRMADA")){responder(r,false,"Nao e possivel cancelar uma marcacao ainda nao confirmada");return;}
            try{
                ContaReply credito=contas.withDeadlineAfter(5,TimeUnit.SECONDS).creditar(MovimentoRequest.newBuilder()
                    .setUtilizador(m.utilizador).setValorCentimos(m.preco).setOperacaoId("reembolso-marcacao:"+m.id).build());
                if(!credito.getSucesso()){responder(r,false,"Nao foi possivel devolver o pagamento: "+credito.getMensagem());return;}
                lock.lock();try{
                    if(!m.estado.equals("CANCELADA")){m.estado="CANCELADA";ocupados.put(m.chave,Math.max(0,ocupados.getOrDefault(m.chave,0)-1));alteracao.signalAll();}
                }finally{lock.unlock();}
                responder(r,true,"Marcacao cancelada e valor devolvido");
            }catch(StatusRuntimeException e){
                responder(r,false,"Resultado do reembolso desconhecido; repita o cancelamento: "+Util.mensagemErro(e));
            }
        }

        @Override public void listar(ListarMarcacoesRequest p,StreamObserver<ListarMarcacoesReply> r) {
            ListarMarcacoesReply.Builder b=ListarMarcacoesReply.newBuilder();
            String chave=Util.chave(p.getCantina(),p.getDia(),p.getRefeicao());
            lock.lock();try{
                if(!p.getCantina().isBlank()&&!p.getDia().isBlank()&&!p.getRefeicao().isBlank())
                    b.setCapacidade(capacidades.getOrDefault(chave,0)).setOcupados(ocupados.getOrDefault(chave,0));
                marcacoes.values().stream()
                    .filter(m->p.getCantina().isBlank()||m.cantina.equalsIgnoreCase(p.getCantina()))
                    .filter(m->p.getDia().isBlank()||m.dia.equals(p.getDia()))
                    .filter(m->p.getRefeicao().isBlank()||m.refeicao.equalsIgnoreCase(p.getRefeicao()))
                    .forEach(m->b.addMarcacoes(MarcacaoInfo.newBuilder().setMarcacaoId(m.id).setUtilizador(m.utilizador)
                        .setCantina(m.cantina).setDia(m.dia).setRefeicao(m.refeicao).setEstado(m.estado).setPrecoCentimos(m.preco)));
            }finally{lock.unlock();}
            r.onNext(b.build());r.onCompleted();
        }

        private static MarcarReply sucesso(Marcacao m,String msg){return MarcarReply.newBuilder().setSucesso(true).setMensagem(msg).setMarcacaoId(m.id).setEstado(m.estado).setPrecoCentimos(m.preco).build();}
        private static MarcarReply falha(String msg){return MarcarReply.newBuilder().setSucesso(false).setMensagem(msg).setEstado("RECUSADA").build();}
        private static void responder(StreamObserver<OperacaoMarcacaoReply> r,boolean ok,String msg){r.onNext(OperacaoMarcacaoReply.newBuilder().setSucesso(ok).setMensagem(msg).build());r.onCompleted();}

        private static class Marcacao {
            final String id,utilizador,cantina,dia,refeicao,chave;final long preco;String estado;
            Marcacao(String id,String u,String c,String d,String f,String k,long p,String e){
                this.id=id;utilizador=u;cantina=c;dia=d;refeicao=f;chave=k;preco=p;estado=e;
            }
        }
    }
}