package uminho.sd;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/** Gere as refeicoes existentes, os pratos e os respetivos precos. Estado apenas em memoria. */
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

        private String chave(String c,String d,String f,String id) { return Util.chave(c,d,f)+"|"+id.trim().toLowerCase(Locale.ROOT); }
        private boolean tipoValido(String tipo) {
            String valor=tipo.trim().toLowerCase(Locale.ROOT);
            return valor.equals("almoco") || valor.equals("almoço") || valor.equals("jantar");
        }

        @Override public void adicionarRefeicao(RefeicaoRequest p,StreamObserver<OperacaoReply> r) {
            boolean ok=!p.getCantina().isBlank()
                && !p.getDia().isBlank()
                && tipoValido(p.getRefeicao())
                && !p.getPrato().isBlank()
                && !p.getPratoId().isBlank()
                && p.getPrecoCentimos()>=0;
            if(ok) {
                lock.lock();
                try {
                    refeicoes.put(chave(p.getCantina(),p.getDia(),p.getRefeicao(),p.getPratoId()),p);
                } finally {
                    lock.unlock();
                }
            }
            String mensagem=ok
                ? "Refeicao guardada"
                : "Dados invalidos: indica cantina, dia, almoco/jantar, prato e preco valido";
            r.onNext(OperacaoReply.newBuilder().setSucesso(ok).setMensagem(mensagem).build());
            r.onCompleted();
        }

        @Override public void consultarRefeicao(ConsultarRefeicaoRequest p,StreamObserver<ConsultarRefeicaoReply> r) {
            RefeicaoRequest f;
            lock.lock();
            try {
                f=refeicoes.get(chave(p.getCantina(),p.getDia(),p.getRefeicao(),p.getPratoId()));
            } finally {
                lock.unlock();
            }
            ConsultarRefeicaoReply.Builder b=ConsultarRefeicaoReply.newBuilder().setEncontrada(f!=null);
            if(f!=null) {
                b.setCantina(f.getCantina())
                    .setDia(f.getDia())
                    .setRefeicao(f.getRefeicao())
                    .setPrato(f.getPrato())
                    .setPrecoCentimos(f.getPrecoCentimos()).setPratoId(f.getPratoId());
            }
            r.onNext(b.build());
            r.onCompleted();
        }

        @Override public void listarRefeicoes(ListarRefeicoesRequest p,StreamObserver<ListarRefeicoesReply> r) {
            ListarRefeicoesReply.Builder b=ListarRefeicoesReply.newBuilder();
            lock.lock();
            try {
                refeicoes.values().stream()
                    .filter(f->p.getCantina().isBlank()||f.getCantina().equalsIgnoreCase(p.getCantina()))
                    .filter(f->p.getDia().isBlank()||f.getDia().equals(p.getDia()))
                    .forEach(f->b.addRefeicoes(ConsultarRefeicaoReply.newBuilder()
                        .setEncontrada(true)
                        .setCantina(f.getCantina())
                        .setDia(f.getDia())
                        .setRefeicao(f.getRefeicao())
                        .setPrato(f.getPrato())
                        .setPrecoCentimos(f.getPrecoCentimos()).setPratoId(f.getPratoId())));
            } finally {
                lock.unlock();
            }
            r.onNext(b.build());
            r.onCompleted();
        }
    }
}