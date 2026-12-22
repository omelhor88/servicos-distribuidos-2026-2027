package uminho.sd;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/** Gere saldos. Cada movimento tem um identificador para ser aplicado uma unica vez. */
public class ContasServer {
    public static void main(String[] args) throws Exception {
        String registo=args.length>0?args[0]:Util.REGISTO_POR_OMISSAO;
        int porto=args.length>1?Integer.parseInt(args[1]):50053;
        Server servidor=ServerBuilder.forPort(porto).addService(new ContasImpl()).build();
        servidor.start();Util.registar(registo,"contas","localhost:"+porto);
        System.out.println("[contas] registado e a escutar em localhost:"+porto);servidor.awaitTermination();
    }
    static class ContasImpl extends ContasGrpc.ContasImplBase {
        private final Lock lock=new ReentrantLock();
        private final Map<String,Long> saldos=new HashMap<>();
        private final Map<String,ContaReply> movimentos=new HashMap<>();
        @Override public void criarConta(CriarContaRequest p,StreamObserver<ContaReply> r) {
            ContaReply out;lock.lock();try{
                if(p.getUtilizador().isBlank()||p.getSaldoInicialCentimos()<0)out=falha("Utilizador ou saldo inicial invalido",0);
                else if(saldos.containsKey(p.getUtilizador()))out=falha("A conta ja existe",saldos.get(p.getUtilizador()));
                else{saldos.put(p.getUtilizador(),p.getSaldoInicialCentimos());out=sucesso("Conta criada",p.getSaldoInicialCentimos());}
            }finally{lock.unlock();}r.onNext(out);r.onCompleted();
        }
        @Override public void carregar(MovimentoRequest p,StreamObserver<ContaReply> r){mover(p,r,1);}
        @Override public void debitar(MovimentoRequest p,StreamObserver<ContaReply> r){mover(p,r,-1);}
        @Override public void creditar(MovimentoRequest p,StreamObserver<ContaReply> r){mover(p,r,1);}
        private void mover(MovimentoRequest p,StreamObserver<ContaReply> r,int sinal) {
            ContaReply out;String id=p.getOperacaoId();String chave=p.getUtilizador()+"|"+id;
            lock.lock();try{
                if(!id.isBlank()&&movimentos.containsKey(chave))out=movimentos.get(chave);
                else if(p.getUtilizador().isBlank()||p.getValorCentimos()<=0||id.isBlank())out=falha("Utilizador, valor ou operacao_id invalido",0);
                else if(!saldos.containsKey(p.getUtilizador()))out=falha("Conta inexistente",0);
                else{
                    long saldo=saldos.get(p.getUtilizador());
                    if(sinal<0&&saldo<p.getValorCentimos())out=falha("Saldo insuficiente",saldo);
                    else{long novo=saldo+sinal*p.getValorCentimos();
                        if(novo<0)out=falha("Saldo nao pode ficar negativo",saldo);
                        else{saldos.put(p.getUtilizador(),novo);out=sucesso(sinal<0?"Debito efetuado":"Credito efetuado",novo);}
                    }
                    movimentos.put(chave,out);
                }
            }finally{lock.unlock();}r.onNext(out);r.onCompleted();
        }
        @Override public void consultarSaldo(ConsultarSaldoRequest p,StreamObserver<ConsultarSaldoReply> r) {
            lock.lock();try{boolean existe=saldos.containsKey(p.getUtilizador());
                r.onNext(ConsultarSaldoReply.newBuilder().setEncontrada(existe).setSaldoCentimos(existe?saldos.get(p.getUtilizador()):0).build());
            }finally{lock.unlock();}r.onCompleted();
        }
        private static ContaReply sucesso(String m,long s){return ContaReply.newBuilder().setSucesso(true).setMensagem(m).setSaldoCentimos(s).build();}
        private static ContaReply falha(String m,long s){return ContaReply.newBuilder().setSucesso(false).setMensagem(m).setSaldoCentimos(s).build();}
    }
}