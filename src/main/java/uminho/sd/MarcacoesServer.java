package uminho.sd;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Gere capacidades e marcacoes. As subscricoes ficam numa fila FIFO.
 * O servidor nao cria uma thread bloqueada por cada subscritor: a chamada
 * Subscrever guarda o stream e regressa; as notificacoes sao enviadas quando
 * uma vaga e atribuida.
 */
public class MarcacoesServer {
    public static void main(String[] args) throws Exception {
        String registo=args.length>0?args[0]:Util.REGISTO_POR_OMISSAO;
        int porto=args.length>1?Integer.parseInt(args[1]):50054;
        String ementas=Util.resolver(registo,"ementas");
        String contas=Util.resolver(registo,"contas");
        Server servidor=ServerBuilder.forPort(porto).addService(new ServicoMarcacoes(ementas,contas)).build();
        servidor.start();
        Util.registar(registo,"marcacoes","localhost:"+porto);
        System.out.println("[marcacoes] registado e a escutar em localhost:"+porto);
        servidor.awaitTermination();
    }

    static class ServicoMarcacoes extends MarcacoesGrpc.MarcacoesImplBase {
        private final Lock lock=new ReentrantLock();
        private final Map<String,Integer> capacidades=new HashMap<>(), ocupados=new HashMap<>();
        private final Map<String,Marcacao> marcacoes=new HashMap<>();
        private final Map<String,Deque<Subscritor>> filas=new HashMap<>();
        private final Map<String,Subscritor> subscricoesPorPedido=new HashMap<>();
        private long proximaOrdem=0, proximaSequencia=0;

        // Um unico executor serializa os envios e os debitos de atribuicoes.
        // Nenhuma thread fica parada a aguardar uma vaga.
        private final ScheduledExecutorService expirador=Executors.newSingleThreadScheduledExecutor(r->{
            Thread t=new Thread(r,"marcacoes-expiracao-subscricoes");
            t.setDaemon(true);
            return t;
        });
        private final ExecutorService despachante=Executors.newSingleThreadExecutor(r->{
            Thread t=new Thread(r,"marcacoes-notificacoes");
            t.setDaemon(true);
            return t;
        });

        private final ManagedChannel canalEmentas,canalContas;
        private final EmentasGrpc.EmentasBlockingStub ementas;
        private final ContasGrpc.ContasBlockingStub contas;

        ServicoMarcacoes(String enderecoEmentas,String enderecoContas) {
            canalEmentas=Util.canal(enderecoEmentas);
            canalContas=Util.canal(enderecoContas);
            ementas=EmentasGrpc.newBlockingStub(canalEmentas);
            contas=ContasGrpc.newBlockingStub(canalContas);
        }

        @Override public void definirCapacidade(CapacidadeRequest p,StreamObserver<OperacaoMarcacaoReply> r) {
            String k=Util.chave(p.getCantina(),p.getDia(),p.getRefeicao())+"|"+p.getPratoId();
            boolean ok=!p.getCantina().isBlank()&&!p.getDia().isBlank()&&!p.getRefeicao().isBlank()&&p.getCapacidade()>=0;
            String msg=ok?"Capacidade definida":"Dados invalidos";
            lock.lock();
            try{
                int ocupacao=ocupados.getOrDefault(k,0);
                if(ok&&p.getCapacidade()<ocupacao){ok=false;msg="A capacidade nao pode ser inferior aos lugares ocupados";}
                if(ok){
                    capacidades.put(k,p.getCapacidade());
                    ocupados.putIfAbsent(k,0);
                    filas.putIfAbsent(k,new ArrayDeque<>());
                    promoverAteEncherLocked(k);
                }
            }finally{lock.unlock();}
            responder(r,ok,msg);
        }

        @Override public void marcar(MarcarRequest p,StreamObserver<MarcarReply> r) {
            if(p.getPedidoId().isBlank()||p.getUtilizador().isBlank()){
                responder(r,falha("pedido_id e utilizador sao obrigatorios"));return;
            }
            if(p.getEsperaSegundos()>0){
                responder(r,falha("A espera funciona por subscricao: use o comando subscrever."));return;
            }
            ConsultarRefeicaoReply refeicao;
            try{
                refeicao=ementas.withDeadlineAfter(4,TimeUnit.SECONDS).consultarRefeicao(
                    ConsultarRefeicaoRequest.newBuilder().setCantina(p.getCantina()).setDia(p.getDia()).setRefeicao(p.getRefeicao()).setPratoId(p.getPratoId()).build());
            }catch(StatusRuntimeException e){
                responder(r,falha("Nao foi possivel consultar Ementas: "+Util.mensagemErro(e)));return;
            }
            if(!refeicao.getEncontrada()){
                responder(r,falha("A refeicao nao existe na ementa"));return;
            }

            String chave=Util.chave(p.getCantina(),p.getDia(),p.getRefeicao())+"|"+p.getPratoId();
            String erro=reservarLugar(p,chave,refeicao.getPrecoCentimos(),refeicao.getPrato());
            if(erro!=null){responder(r,falha(erro));return;}
            Marcacao m;
            lock.lock();try{m=marcacoes.get(p.getPedidoId());}finally{lock.unlock();}

            // O mesmo pedido_id reutiliza a mesma chave de debito em Contas.
            try{
                ContaReply debito=contas.withDeadlineAfter(5,TimeUnit.SECONDS).debitar(MovimentoRequest.newBuilder()
                    .setUtilizador(m.utilizador).setValorCentimos(m.preco).setOperacaoId("debito-marcacao:"+m.id).build());
                if(!debito.getSucesso()){
                    libertarReserva(m.id);
                    responder(r,falha("Marcacao recusada: "+debito.getMensagem()));return;
                }
                lock.lock();try{m.estado="CONFIRMADA";}finally{lock.unlock();}
                responder(r,sucesso(m,"Marcacao confirmada e refeicao debitada"));
            }catch(StatusRuntimeException e){
                // O resultado pode ser desconhecido. Mantem-se a reserva e repete-se o mesmo pedido_id.
                responder(r,MarcarReply.newBuilder().setSucesso(false)
                    .setMensagem("Resultado do debito desconhecido; repita o mesmo pedido_id: "+Util.mensagemErro(e))
                    .setMarcacaoId(m.id).setEstado(m.estado).setPrecoCentimos(m.preco).build());
            }
        }

        /** Reserva atomicamente um lugar; um pedido novo nunca ultrapassa subscritores. */
        private String reservarLugar(MarcarRequest p,String chave,long preco,String prato) {
            lock.lock();
            try{
                Marcacao existente=marcacoes.get(p.getPedidoId());
                if(existente!=null){
                    if(!existente.utilizador.equals(p.getUtilizador())||!existente.chave.equals(chave))
                        return "pedido_id ja utilizado para outra marcacao";
                    if(existente.estado.equals("CONFIRMADA")||existente.estado.equals("PENDENTE"))return null;
                    return "Este pedido foi cancelado";
                }
                if(!capacidades.containsKey(chave))return "A capacidade desta refeicao ainda nao foi configurada";
                Deque<Subscritor> fila=filas.computeIfAbsent(chave,k->new ArrayDeque<>());
                if(!fila.isEmpty())return "Existem subscritores a espera; a ordem de chegada e respeitada";
                if(ocupados.getOrDefault(chave,0)>=capacidades.get(chave))
                    return "Refeicao esgotada; use subscrever para receber uma notificacao";
                ocuparLugarLocked(p,chave,preco,prato);
                return null;
            }finally{lock.unlock();}
        }

        private void ocuparLugarLocked(MarcarRequest p,String chave,long preco,String prato) {
            ocupados.put(chave,ocupados.getOrDefault(chave,0)+1);
            marcacoes.put(p.getPedidoId(),new Marcacao(p.getPedidoId(),p.getUtilizador(),p.getCantina(),
                p.getDia(),p.getRefeicao(),chave,preco,"PENDENTE",p.getPratoId(),prato));
        }

        @Override public void subscrever(SubscreverRequest p,StreamObserver<EventoSubscricao> resposta) {
            @SuppressWarnings("unchecked")
            ServerCallStreamObserver<EventoSubscricao> stream=(ServerCallStreamObserver<EventoSubscricao>)resposta;
            Subscritor s=new Subscritor(p,stream,0);
            stream.setOnCancelHandler(()->removerSubscritor(s));

            if(p.getPedidoId().isBlank()||p.getUtilizador().isBlank()||p.getCantina().isBlank()
                ||p.getDia().isBlank()||p.getRefeicao().isBlank()){
                enviarEFechar(s,evento("ERRO","Todos os campos sao obrigatorios",p.getPedidoId(),"","RECUSADA",0,0,0));
                return;
            }

            ConsultarRefeicaoReply refeicao;
            try{
                refeicao=ementas.withDeadlineAfter(4,TimeUnit.SECONDS).consultarRefeicao(
                    ConsultarRefeicaoRequest.newBuilder().setCantina(p.getCantina()).setDia(p.getDia())
                        .setRefeicao(p.getRefeicao()).setPratoId(p.getPratoId()).build());
            }catch(StatusRuntimeException e){
                enviarEFechar(s,evento("ERRO","Nao foi possivel consultar Ementas: "+Util.mensagemErro(e),
                    p.getPedidoId(),"","RECUSADA",0,0,0));
                return;
            }
            if(!refeicao.getEncontrada()){
                enviarEFechar(s,evento("ERRO","A refeicao nao existe na ementa",p.getPedidoId(),"","RECUSADA",0,0,0));
                return;
            }
            s.preco=refeicao.getPrecoCentimos(); s.prato=refeicao.getPrato();

            String chave=Util.chave(p.getCantina(),p.getDia(),p.getRefeicao())+"|"+p.getPratoId();
            lock.lock();
            try{
                if(stream.isCancelled()||!s.ativo)return;
                Marcacao existente=marcacoes.get(p.getPedidoId());
                if(existente!=null){
                    if(!existente.utilizador.equals(p.getUtilizador())||!existente.chave.equals(chave)){
                        enviarEFechar(s,evento("ERRO","pedido_id ja utilizado para outra marcacao",
                            p.getPedidoId(),"","RECUSADA",0,0,0));
                    }else{
                        enviarEFechar(s,evento("PEDIDO_EXISTENTE","Este pedido ja tem estado registado",
                            existente.id,existente.id,existente.estado,existente.preco,0,++proximaSequencia));
                    }
                    return;
                }
                if(subscricoesPorPedido.containsKey(p.getPedidoId())){
                    enviarEFechar(s,evento("ERRO","Ja existe uma subscricao com este pedido_id",
                        p.getPedidoId(),"","RECUSADA",0,0,0));
                    return;
                }
                if(!capacidades.containsKey(chave)){
                    enviarEFechar(s,evento("ERRO","A capacidade desta refeicao ainda nao foi configurada",
                        p.getPedidoId(),"","RECUSADA",0,0,0));
                    return;
                }
                if(ocupados.getOrDefault(chave,0)<capacidades.get(chave)){
                    enviarEFechar(s,evento("LUGAR_DISPONIVEL","A refeicao ainda tem lugares; use marcar",
                        p.getPedidoId(),"","DISPONIVEL",0,0,++proximaSequencia));
                    return;
                }

                s.ordem=++proximaOrdem;
                filas.computeIfAbsent(chave,k->new ArrayDeque<>()).addLast(s);
                subscricoesPorPedido.put(p.getPedidoId(),s);
                if(p.getPrazoSegundos()>0){
                    s.expiracao=expirador.schedule(()->expirarSubscritor(s),p.getPrazoSegundos(),TimeUnit.SECONDS);
                }
                // O ACK e enviado antes de libertar o lock; qualquer evento posterior
                // sera enviado pelo executor, preservando a ordem no stream.
                enviar(s,evento("SUBSCRICAO_REGISTADA","Subscricao registada; a aguardar pela sua vez",
                    p.getPedidoId(),"","A_AGUARDAR",0,s.ordem,++proximaSequencia));
            }finally{lock.unlock();}
        }

        private void removerSubscritor(Subscritor s) {
            lock.lock();
            try{
                Deque<Subscritor> fila=filas.get(s.chave);
                if(fila!=null)fila.remove(s);
                subscricoesPorPedido.remove(s.pedidoId,s);
                if(s.expiracao!=null)s.expiracao.cancel(false);
                s.ativo=false;
            }finally{lock.unlock();}
        }

        /** Remove uma subscricao cujo prazo terminou, sem reservar uma thread enquanto espera. */
        private void expirarSubscritor(Subscritor s) {
            boolean expirou=false;
            long sequencia=0;
            lock.lock();
            try{
                if(subscricoesPorPedido.remove(s.pedidoId,s)){
                    Deque<Subscritor> fila=filas.get(s.chave);
                    if(fila!=null)fila.remove(s);
                    sequencia=++proximaSequencia;
                    expirou=true;
                }
            }finally{lock.unlock();}
            if(expirou){
                enviarEFechar(s,evento("PRAZO_EXPIRADO","O prazo da subscricao terminou",
                    s.pedidoId,"","EXPIRADA",0,s.ordem,sequencia));
            }
        }

        /** Liberta a reserva de um debito recusado e promove o proximo subscritor, se existir. */
        private void libertarReserva(String id) {
            lock.lock();
            try{
                Marcacao m=marcacoes.get(id);
                if(m!=null&&m.estado.equals("PENDENTE")){
                    ocupados.put(m.chave,Math.max(0,ocupados.getOrDefault(m.chave,0)-1));
                    marcacoes.remove(id);
                    promoverAteEncherLocked(m.chave);
                }
            }finally{lock.unlock();}
        }

        @Override public void cancelar(CancelarRequest p,StreamObserver<OperacaoMarcacaoReply> r) {
            Marcacao m;
            lock.lock();try{m=marcacoes.get(p.getMarcacaoId());}finally{lock.unlock();}
            if(m==null){responder(r,false,"Marcacao inexistente");return;}
            if(m.estado.equals("CANCELADA")){responder(r,true,"Marcacao ja estava cancelada");return;}
            if(!m.estado.equals("CONFIRMADA")){responder(r,false,"Nao e possivel cancelar uma marcacao ainda nao confirmada");return;}
            try{
                ContaReply credito=contas.withDeadlineAfter(5,TimeUnit.SECONDS).creditar(MovimentoRequest.newBuilder()
                    .setUtilizador(m.utilizador).setValorCentimos(m.preco).setOperacaoId("reembolso-marcacao:"+m.id).build());
                if(!credito.getSucesso()){
                    responder(r,false,"Nao foi possivel devolver o pagamento: "+credito.getMensagem());return;
                }
                lock.lock();
                try{
                    if(!m.estado.equals("CANCELADA")){
                        m.estado="CANCELADA";
                        ocupados.put(m.chave,Math.max(0,ocupados.getOrDefault(m.chave,0)-1));
                        // A reserva para o primeiro subscritor e feita dentro do mesmo lock
                        // que liberta o lugar: um pedido novo nao consegue ultrapassa-lo.
                        promoverAteEncherLocked(m.chave);
                    }
                }finally{lock.unlock();}
                responder(r,true,"Marcacao cancelada e valor devolvido");
            }catch(StatusRuntimeException e){
                responder(r,false,"Resultado do reembolso desconhecido; repita o cancelamento: "+Util.mensagemErro(e));
            }
        }

        /** Deve ser chamado com o lock adquirido. Reserva lugares para subscritores por FIFO. */
        private void promoverAteEncherLocked(String chave) {
            Deque<Subscritor> fila=filas.computeIfAbsent(chave,k->new ArrayDeque<>());
            while(ocupados.getOrDefault(chave,0)<capacidades.getOrDefault(chave,0)&&!fila.isEmpty()){
                Subscritor proximo=fila.pollFirst();
                if(!proximo.ativo)continue;
                subscricoesPorPedido.remove(proximo.pedidoId,proximo);
                if(proximo.expiracao!=null)proximo.expiracao.cancel(false);
                MarcarRequest pedido=MarcarRequest.newBuilder().setPedidoId(proximo.pedidoId)
                    .setUtilizador(proximo.utilizador).setCantina(proximo.cantina).setDia(proximo.dia)
                    .setRefeicao(proximo.refeicao).setPratoId(proximo.pratoId).build();
                ocuparLugarLocked(pedido,chave,proximo.preco,proximo.prato);
                long seq=++proximaSequencia;
                List<Subscritor> restantes=new ArrayList<>(fila);
                Atribuicao atribuicao=new Atribuicao(proximo,marcacoes.get(proximo.pedidoId),seq,restantes);
                // execute() e nao bloqueante; o executor serializa os envios e os debitos.
                despachante.execute(()->concluirAtribuicao(atribuicao));
            }
        }

        private void concluirAtribuicao(Atribuicao a) {
            try{
                ContaReply debito=contas.withDeadlineAfter(5,TimeUnit.SECONDS).debitar(MovimentoRequest.newBuilder()
                    .setUtilizador(a.marcacao.utilizador).setValorCentimos(a.marcacao.preco)
                    .setOperacaoId("debito-marcacao:"+a.marcacao.id).build());
                if(!debito.getSucesso()){
                    libertarReserva(a.marcacao.id);
                    enviarEFechar(a.subscritor,evento("RESERVA_RECUSADA",
                        "A vaga ficou disponivel, mas o debito foi recusado: "+debito.getMensagem(),
                        a.marcacao.id,"","RECUSADA",a.marcacao.preco,a.subscritor.ordem,a.sequencia));
                    return;
                }
                lock.lock();try{a.marcacao.estado="CONFIRMADA";}finally{lock.unlock();}
                enviarEFechar(a.subscritor,evento("RESERVA_CONFIRMADA",
                    "Foi-lhe atribuida uma vaga e o pagamento foi efetuado",
                    a.marcacao.id,a.marcacao.id,"CONFIRMADA",a.marcacao.preco,a.subscritor.ordem,a.sequencia));
                EventoSubscricao aviso=evento("LUGAR_LIBERTADO",
                    "Foi libertado um lugar, atribuido a um subscritor com ordem de chegada anterior",
                    "","","",0,0,a.sequencia);
                for(Subscritor s:a.restantes)enviar(s,aviso);
            }catch(StatusRuntimeException e){
                // Nao se liberta o lugar: o debito pode ter sido aplicado sem a resposta chegar.
                enviarEFechar(a.subscritor,evento("RESULTADO_DESCONHECIDO",
                    "Nao foi possivel confirmar o resultado do debito; repita marcar com o mesmo pedido_id: "+Util.mensagemErro(e),
                    a.marcacao.id,a.marcacao.id,"PENDENTE",a.marcacao.preco,a.subscritor.ordem,a.sequencia));
            }
        }

        @Override public void listar(ListarMarcacoesRequest p,StreamObserver<ListarMarcacoesReply> r) {
            ListarMarcacoesReply.Builder b=ListarMarcacoesReply.newBuilder();

            // Sem prato_id, consultar primeiro todas as opcoes da ementa para este dia.
            List<ConsultarRefeicaoReply> pratos=new ArrayList<>();
            try{
                if(!p.getCantina().isBlank()&&!p.getDia().isBlank()){
                    ListarRefeicoesReply e=ementas.withDeadlineAfter(4,TimeUnit.SECONDS).listarRefeicoes(
                        ListarRefeicoesRequest.newBuilder().setCantina(p.getCantina()).setDia(p.getDia()).build());
                    for(ConsultarRefeicaoReply f:e.getRefeicoesList()){
                        if(p.getRefeicao().isBlank()||f.getRefeicao().equalsIgnoreCase(p.getRefeicao())){
                            if(p.getPratoId().isBlank()||f.getPratoId().equals(p.getPratoId()))pratos.add(f);
                        }
                    }
                }
            }catch(StatusRuntimeException e){
                r.onError(io.grpc.Status.UNAVAILABLE.withDescription(
                    "Nao foi possivel consultar as opcoes da ementa: "+Util.mensagemErro(e)).asRuntimeException());
                return;
            }

            lock.lock();
            try{
                for(ConsultarRefeicaoReply prato:pratos){
                    String chave=Util.chave(prato.getCantina(),prato.getDia(),prato.getRefeicao())+"|"+prato.getPratoId();
                    int capacidade=capacidades.getOrDefault(chave,0);
                    int ocupacao=ocupados.getOrDefault(chave,0);
                    int confirmadas=(int)marcacoes.values().stream()
                        .filter(m->m.chave.equals(chave)&&m.estado.equals("CONFIRMADA")).count();
                    b.addResumoPratos(ResumoPrato.newBuilder().setPratoId(prato.getPratoId())
                        .setPrato(prato.getPrato()).setCapacidade(capacidade).setOcupados(ocupacao)
                        .setConfirmadas(confirmadas));
                }
                marcacoes.values().stream()
                    .filter(m->p.getCantina().isBlank()||m.cantina.equalsIgnoreCase(p.getCantina()))
                    .filter(m->p.getDia().isBlank()||m.dia.equals(p.getDia()))
                    .filter(m->p.getRefeicao().isBlank()||m.refeicao.equalsIgnoreCase(p.getRefeicao()))
                    .filter(m->p.getPratoId().isBlank()||m.pratoId.equals(p.getPratoId()))
                    .forEach(m->b.addMarcacoes(MarcacaoInfo.newBuilder().setMarcacaoId(m.id).setUtilizador(m.utilizador)
                        .setCantina(m.cantina).setDia(m.dia).setRefeicao(m.refeicao).setEstado(m.estado)
                        .setPrecoCentimos(m.preco).setPratoId(m.pratoId).setPrato(m.prato)));
                if(!p.getPratoId().isBlank()&&pratos.size()==1){
                    String chave=Util.chave(p.getCantina(),p.getDia(),p.getRefeicao())+"|"+p.getPratoId();
                    b.setCapacidade(capacidades.getOrDefault(chave,0)).setOcupados(ocupados.getOrDefault(chave,0));
                }
            }finally{lock.unlock();}
            r.onNext(b.build());r.onCompleted();
        }

        private static EventoSubscricao evento(String tipo,String mensagem,String pedido,String marcacao,
                String estado,long preco,long ordem,long sequencia) {
            return EventoSubscricao.newBuilder().setTipo(tipo).setMensagem(mensagem).setPedidoId(pedido)
                .setMarcacaoId(marcacao).setEstado(estado).setPrecoCentimos(preco)
                .setOrdemChegada(ordem).setSequencia(sequencia).build();
        }

        private void enviar(Subscritor s,EventoSubscricao e) {
            boolean falhou=false;
            synchronized(s){
                if(!s.ativo)return;
                try{s.stream.onNext(e);}catch(RuntimeException ex){s.ativo=false;falhou=true;}
            }
            if(falhou)removerSubscritor(s);
        }

        private static void enviarEFechar(Subscritor s,EventoSubscricao e) {
            synchronized(s){
                if(!s.ativo)return;
                try{s.stream.onNext(e);s.stream.onCompleted();}
                catch(RuntimeException ignored){ }
                finally{s.ativo=false;}
            }
        }

        private static MarcarReply sucesso(Marcacao m,String msg) {
            return MarcarReply.newBuilder().setSucesso(true).setMensagem(msg).setMarcacaoId(m.id)
                .setEstado(m.estado).setPrecoCentimos(m.preco).build();
        }
        private static MarcarReply falha(String msg) {
            return MarcarReply.newBuilder().setSucesso(false).setMensagem(msg).setEstado("RECUSADA").build();
        }
        private static void responder(StreamObserver<MarcarReply> r,MarcarReply resposta) {
            r.onNext(resposta);r.onCompleted();
        }
        private static void responder(StreamObserver<OperacaoMarcacaoReply> r,boolean ok,String msg) {
            r.onNext(OperacaoMarcacaoReply.newBuilder().setSucesso(ok).setMensagem(msg).build());r.onCompleted();
        }

        private static class Subscritor {
            final String pedidoId,utilizador,cantina,dia,refeicao,chave,pratoId;
            long preco; String prato;
            final ServerCallStreamObserver<EventoSubscricao> stream;
            volatile boolean ativo=true;
            ScheduledFuture<?> expiracao;
            long ordem;
            Subscritor(SubscreverRequest p,ServerCallStreamObserver<EventoSubscricao> stream,long preco) {
                pedidoId=p.getPedidoId();utilizador=p.getUtilizador();cantina=p.getCantina();
                dia=p.getDia();refeicao=p.getRefeicao();pratoId=p.getPratoId();chave=Util.chave(cantina,dia,refeicao)+"|"+pratoId;
                this.stream=stream;this.preco=preco;
            }
        }

        private static class Atribuicao {
            final Subscritor subscritor;
            final Marcacao marcacao;
            final long sequencia;
            final List<Subscritor> restantes;
            Atribuicao(Subscritor s,Marcacao m,long seq,List<Subscritor> restantes) {
                subscritor=s;marcacao=m;sequencia=seq;this.restantes=restantes;
            }
        }

        private static class Marcacao {
            final String id,utilizador,cantina,dia,refeicao,chave,pratoId,prato;
            final long preco;
            String estado;
            Marcacao(String id,String u,String c,String d,String f,String k,long p,String e,String pratoId,String prato) {
                this.id=id;utilizador=u;cantina=c;dia=d;refeicao=f;chave=k;preco=p;estado=e;this.pratoId=pratoId;this.prato=prato;
            }
        }
    }
}
