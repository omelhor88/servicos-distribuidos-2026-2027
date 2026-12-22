package uminho.sd;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/** Gere as refeicoes existentes e os respetivos precos. Estado apenas em memoria. */
public class EmentasServer {
    public static void main(String[] args) throws Exception {
        String registo=args.length>0?args[0]:Util.REGISTO_POR_OMISSAO;
        int porto=args.length>1?Integer.parseInt(args[1]):50052;
        Server servidor=ServerBuilder.forPort(porto).addService(new EmentasImpl()).build();
        servidor.start();
        Util.registar(registo,"ementas","localhost:"+porto);
        System.out.println("[ementas] registado e a escutar em localhost:"+porto);
        servidor.awaitTermination();
    }
    static class EmentasImpl extends EmentasGrpc.EmentasImplBase {
        private final Lock lock=new ReentrantLock();
        private final Map<String,RefeicaoRequest> refeicoes=new LinkedHashMap<>();
        @Override public void adicionarRefeicao(RefeicaoRequest p,StreamObserver<OperacaoReply> r) {
            boolean ok=!p.getCantina().isBlank()&&!p.getDia().isBlank()&&!p.getRefeicao().isBlank()&&p.getPrecoCentimos()>=0;
            if(ok){lock.lock();try{refeicoes.put(Util.chave(p.getCantina(),p.getDia(),p.getRefeicao()),p);}finally{lock.unlock();}}
            r.onNext(OperacaoReply.newBuilder().setSucesso(ok).setMensagem(ok?"Refeicao guardada":"Dados invalidos").build());r.onCompleted();
        }
        @Override public void consultarRefeicao(ConsultarRefeicaoRequest p,StreamObserver<ConsultarRefeicaoReply> r) {
            RefeicaoRequest f;lock.lock();try{f=refeicoes.get(Util.chave(p.getCantina(),p.getDia(),p.getRefeicao()));}finally{lock.unlock();}
            ConsultarRefeicaoReply.Builder b=ConsultarRefeicaoReply.newBuilder().setEncontrada(f!=null);
            if(f!=null)b.setCantina(f.getCantina()).setDia(f.getDia()).setRefeicao(f.getRefeicao()).setPrecoCentimos(f.getPrecoCentimos());
            r.onNext(b.build());r.onCompleted();
        }
        @Override public void listarRefeicoes(ListarRefeicoesRequest p,StreamObserver<ListarRefeicoesReply> r) {
            ListarRefeicoesReply.Builder b=ListarRefeicoesReply.newBuilder();
            lock.lock();try{refeicoes.values().stream()
                .filter(f->p.getCantina().isBlank()||f.getCantina().equalsIgnoreCase(p.getCantina()))
                .filter(f->p.getDia().isBlank()||f.getDia().equals(p.getDia()))
                .forEach(f->b.addRefeicoes(ConsultarRefeicaoReply.newBuilder().setEncontrada(true)
                    .setCantina(f.getCantina()).setDia(f.getDia()).setRefeicao(f.getRefeicao()).setPrecoCentimos(f.getPrecoCentimos())));
            }finally{lock.unlock();}
            r.onNext(b.build());r.onCompleted();
        }
    }
}