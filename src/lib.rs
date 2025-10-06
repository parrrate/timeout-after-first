use std::{
    pin::Pin,
    task::{Context, Poll},
};

use futures_core::Stream;
use pin_project::pin_project;

#[pin_project(project = StateProj)]
enum State<F, Fut> {
    Fn(Option<F>),
    Fut(#[pin] Fut),
}

impl<F: FnOnce() -> Fut, Fut> State<F, Fut> {
    fn start(mut self: Pin<&mut Self>) {
        if let StateProj::Fn(f) = self.as_mut().project() {
            let fut = f.take().expect("invalid state")();
            self.set(Self::Fut(fut));
        }
    }
}

impl<F, Fut: Future> Future for State<F, Fut> {
    type Output = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let StateProj::Fut(fut) = self.project() {
            fut.poll(cx)
        } else {
            Poll::Pending
        }
    }
}

#[pin_project]
pub struct TimeoutAfterFirst<S, F, Fut> {
    #[pin]
    stream: S,
    #[pin]
    state: State<F, Fut>,
}

impl<S: Stream, F: FnOnce() -> Fut, Fut: Future<Output = ()>> Stream
    for TimeoutAfterFirst<S, F, Fut>
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        if this.state.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        this.stream.poll_next(cx).map(|item| {
            if item.is_some() {
                this.state.start();
            }
            item
        })
    }
}

pub trait TimeoutAfterFirstExt: Sized + Stream {
    fn timeout_after_first<F: FnOnce() -> Fut, Fut: Future<Output = ()>>(
        self,
        f: F,
    ) -> TimeoutAfterFirst<Self, F, Fut> {
        TimeoutAfterFirst {
            stream: self,
            state: State::Fn(Some(f)),
        }
    }
}

impl<S: Stream> TimeoutAfterFirstExt for S {}
