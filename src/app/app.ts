import { Component, signal } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { Subject, map, tap, delay, filter, share } from 'rxjs';

@Component({
  selector: 'app-root',
  imports: [FormsModule],
  templateUrl: './app.html',
  styleUrl: './app.css'
})
export class App { 
  // The source Subject
  private clickSubject = new Subject<number>();
  
  // Stream 1-4 items
  protected firstItems = signal<{randomVal: number, timestamp: number}[]>([]);
  protected secondItems = signal<{randomVal: number, timestamp: number}[]>([]);
  protected fallingItems = signal<{randomVal: number, timestamp: number}[]>([]);
  protected fourthItems = signal<{randomVal: number, timestamp: number}[]>([]);
  
  // Toggle state
  protected passToStream2 = signal(false); // Can also use model()
  
  // Summation
  protected sum = signal(0);
  
  // Animation speeds (in ms)
  protected readonly stream1Speed = signal(2000);
  protected readonly stream2Speed = signal(1000);
  protected readonly stream3Speed = signal(550);
  protected readonly stream4Speed = signal(1250);

  constructor() {
    this.initSubscriptions();
  }

  protected emitValue() {
    // Emit a random number between 1 and 10 for easier summation checking
    const randomVal = Math.floor(Math.random() * 10) + 1;
    this.clickSubject.next(randomVal);
  }

  private initSubscriptions() {
    // 1. First Stream Pipeline
    const stream1$ = this.clickSubject.pipe(
      // Map to object with timestamp
      map(randomVal => ({ randomVal, timestamp: Date.now() })),
      // Add to first stream visual
      tap(item => this.firstItems.update(current => [...current, item])),
      // Move across screen (wait)
      delay(this.stream1Speed()),
      // Remove from first stream visual
      tap(item => this.firstItems.update(current => current.filter(i => i.timestamp !== item.timestamp))),
      share() // Share execution so side-effects don't run double upon multiple inner subscriptions
    );

    // 2. Second Stream Pipeline (chains off the first)
    const stream2$ = stream1$.pipe(
      // Check if we should proceed to second stream
      filter(() => this.passToStream2()),
      // Map to new timestamp for second stream
      map(item => ({ ...item, timestamp: Date.now() })),
      // Add to second stream visual
      tap(item => this.secondItems.update(current => [...current, item])),
      // Move across screen (wait)
      delay(this.stream2Speed()),
      // Remove from second stream and sum
      tap(item => {
        this.secondItems.update(current => current.filter(i => i.timestamp !== item.timestamp));
        this.sum.update(s => s + item.randomVal);
      })
    );

    // 3. Third Stream Pipeline (Falling items)
    const stream3$ = stream1$.pipe(
      // Check if we should NOT proceed to second stream (fall off)
      filter(() => !this.passToStream2()),
      // Map to new timestamp for falling items
      map(item => ({ ...item, timestamp: Date.now() })),
      // Add to falling items visual
      tap(item => this.fallingItems.update(current => [...current, item])),
      // Wait for fall animation
      delay(this.stream3Speed()), // Short animation for falling
      // Remove from falling items (and pass to stream 4)
      tap(item => this.fallingItems.update(current => current.filter(i => i.timestamp !== item.timestamp)))
    );
    
    // 4. Fourth Stream Pipeline (Left to Right)
    const stream4$ = stream3$.pipe(
        // Map to new timestamp for stream 4
        map(item => ({ ...item, timestamp: Date.now() })),
        // Add to stream 4 visual
        tap(item => this.fourthItems.update(current => [...current, item])),
        // Wait for L->R animation
        delay(this.stream4Speed()),
        // Remove from stream 4
        tap(item => this.fourthItems.update(current => current.filter(i => i.timestamp !== item.timestamp)))
    );

    // Subscribe to start the flows
    stream2$.subscribe();
    stream4$.subscribe();
  }

  protected clear() {
    this.firstItems.set([]);
    this.secondItems.set([]);
    this.fallingItems.set([]);
    this.fourthItems.set([]);
    this.sum.set(0);
  }
}
