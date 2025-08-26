package co.com.techskill.lab2.library.service.impl;

import co.com.techskill.lab2.library.config.PetitionMapper;
import co.com.techskill.lab2.library.config.PetitionMapperImpl;
import co.com.techskill.lab2.library.domain.dto.PetitionDTO;
import co.com.techskill.lab2.library.repository.IBookRepository;
import co.com.techskill.lab2.library.repository.IPetitionRepository;
import co.com.techskill.lab2.library.service.IPetitionService;

import co.com.techskill.lab2.library.service.dummy.BookService;
import co.com.techskill.lab2.library.service.dummy.PetitionService;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

@Service
public class PetitionServiceImpl implements IPetitionService {

    private final PetitionService petitionRepository;
    private final BookService bookRepository;
    private final PetitionMapper petitionMapper;
    CircuitBreaker circuitBreaker = CircuitBreaker.ofDefaults("petitionService");
    public static final Integer DAY_GREATER = 3;

    public PetitionServiceImpl(PetitionService petitionRepository, BookService bookRepository) {
        this.petitionRepository = petitionRepository;
        this.bookRepository = bookRepository;
        this.petitionMapper = new PetitionMapperImpl();
    }
    @Override
    public Flux<PetitionDTO> findALl() {
        return petitionRepository
                .dummyFindAll();
    }

    @Override
    public Mono<PetitionDTO> findById(String id) {
        return petitionRepository
                .dummyFindById(id);
    }

    @Override
    public Mono<PetitionDTO> save(PetitionDTO petitionDTO) {
        petitionDTO.setPetitionId(UUID.randomUUID().toString().substring(0,10));
        petitionDTO.setSentAt(LocalDate.now());
        return petitionRepository
                .save(petitionMapper.toEntity(petitionDTO));
    }

    @Override
    public Flux<PetitionDTO> findByPriority(Integer p) {
        return petitionRepository.dummyFindAll()
                .filter(petition -> Objects.equals(petition.getPriority(), p));
    }

    @Override
    public Flux<String> checkPriorities(PetitionDTO petitionDTO) {
        return findByPriority(petitionDTO.getPriority())
                .map(pt -> LocalTime.now() + " - Check priority with level: " + pt.getPriority()
                        + ", Petition ID: " + pt.getPetitionId()
                        + ", For book ID: " + pt.getBookId() + "\n")
                .delayElements(Duration.ofMillis(1000))
                .doOnNext(System.out::print);
    }

    //TO-DO: Simular una petición con tipo = LEND que falla si el libro asociado no está disponible.
    @Override
    public Flux<String> processPetition(PetitionDTO petitionDTO) {
        return petitionRepository.dummyFindAll()
                .filter(petition -> "LEND".equals(petitionDTO.getType()))
                .switchIfEmpty(Mono.error(new RuntimeException("Petition of type LEND not found")))
                .flatMap(petition -> bookRepository.dummyFindById(petition.getBookId())
                        .map(book -> "Petition approved for book: " + book.getBookId())

                ).onErrorResume(e -> Mono.just("Petition failed for book: " + petitionDTO.getBookId() + e.getMessage()));

    }


    @Override
    public Mono<String> simulateIntermittency(PetitionDTO petitionDTO) {
        return petitionRepository.dummyFindById(petitionDTO.getPetitionId())
                .switchIfEmpty(Mono.error(new RuntimeException("Petition not found")))
                .flatMap(petition -> {
                            if (Math.random() < 0.5) {
                                return Mono.error(new RuntimeException("Intermitence failure"));
                            }
                            return Mono.just("Petition processed: "+petition.getPetitionId());
                        }
                )
                .timeout(Duration.ofSeconds(5))
                .transformDeferred(CircuitBreakerOperator.of(circuitBreaker))
                //.retryWhen(Retry.max(3).filter(e -> !(e instanceof CallNotPermittedException)))
                .retry(1)
                .onErrorResume(e -> Mono.just("Petition failed: "+petitionDTO.getPetitionId() + " - " + e.getMessage()));

    }

    /**
     * Metodo que va procesar la verificacion de las peticiones que sean mayores a 3 dias
     * */
    @Override
    public Flux<String> processPetitions() {
        return petitionRepository.dummyFindAll()
                .flatMap(petitionDTO -> {
                    if(isGreaterTo(petitionDTO.getSentAt(),DAY_GREATER)){
                        return Flux.error(new RuntimeException("{"+petitionDTO.toString()+" No se puede procesar fecha envaida hace 3 dias},"));
                    }

                    return Flux.just("{Peticion Pocesada: "+petitionDTO.toString()+"},");
                })
                .timeout(Duration.ofSeconds(5))
                .doOnNext(System.out::println)
                .doOnError(System.out::println)
                .transformDeferred(CircuitBreakerOperator.of(circuitBreaker))
                .onErrorResume(e->Flux.just("La peticion ha fallado: "+e.getMessage()))
                .retry(2);
    }

    /**
     * Validacion que la fecha no sea mayor a 3 dias
     * */
    private Boolean isGreaterTo(LocalDate date,Integer number){
        return ChronoUnit.DAYS.between(date,LocalDate.now()) > number;
    }


}
